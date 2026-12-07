"""Read-only PostgreSQL evidence and exact replay (no generated probe records)."""
from collections import Counter
from contextlib import contextmanager, closing
import json
from datetime import timedelta
import os
from pathlib import Path
from urllib.parse import urlencode

from integration.orchestration.launch_checks import ack_count
from integration.orchestration.run_manifest import require, utc


@contextmanager
def read_cursor():
    import psycopg2
    from psycopg2.extras import RealDictCursor
    with closing(psycopg2.connect(os.environ["SDN_QA_READBACK_DATABASE_URL"], connect_timeout=5)) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SET LOCAL TIME ZONE 'UTC'")
            cur.execute("SET LOCAL statement_timeout = '30s'")
            yield cur


def records(path):
    with Path(path).open(encoding="utf-8") as stream:
        for line in stream:
            require(line.endswith("\n"), f"Truncated producer record: {Path(path).name}")
            yield json.loads(line)


def keyed(rows, keys):
    result = {}
    for row in rows:
        key = tuple(row[field] for field in keys)
        require(key not in result, "Duplicate producer/DB key")
        result[key] = row
    return result


def compare_rows(cursor, table, run, expected, keys):
    # Table names are internal constants; all run_id values are parameters.
    require(table in {"demand_observations", "link_samples", "traffic_actual"}, "Unexpected read-back table")
    cursor.execute(f"SELECT * FROM public.{table} WHERE run_id=%s", (run["run_id"],))
    stored = keyed(cursor.fetchall(), keys)
    raw = keyed(expected, keys)
    require(stored.keys() == raw.keys(), f"{table}: producer/DB key coverage differs")
    for key, expected in raw.items():
        row = stored[key]
        require(row["topology_id"] == run["topology_id"] and
                all(row[k] == v for k, v in expected.items()), f"{table}: stored content differs")
    return len(raw)


def verify_network(raw, run, topology, network_http):
    from data.ingestion.online_models import Demand, LinkBatch, TrafficBatch
    raw = Path(raw)
    demand, links, traffic = [], [], []
    link_batches, traffic_batches = [], []
    original_demand = []
    flow_set = {x["flow_group_id"] for x in topology["flow_groups"]}
    expected_links = {x["link_id"] for x in topology["links"] if x["from_port"] > 0}
    active = run["warmup_s"] + run["measurement_s"]
    for i in range(1, 9):
        for body in records(raw / f"releases_h{i}.jsonl"):
            model = Demand.model_validate(body)
            require(model.run_id == run["run_id"], "Foreign demand record")
            original_demand.append(body)
            demand.append(model.model_dump())
    require(len(demand) == len(flow_set) * active and
            {(r["flow_group_id"], r["bin_index"]) for r in demand} ==
            {(f, b) for f in flow_set for b in range(active)}, "Incomplete demand releases")
    require(len(flow_set) == 48 and len(expected_links) == 24, "Invalid topology coverage")
    stored_link_columns = {"link_id", "measure_switch", "measure_port", "tx_bytes_total",
                           "delta_bytes", "delta_t_s", "port_tx_mbps", "counter_status"}
    seen_batches, telemetry_bins = set(), set()
    total_bins = active + run["manifest"]["phases"]["drain_seconds"]
    for body in records(raw / "link_samples.jsonl"):
        model = LinkBatch.model_validate(body)
        require(model.run_id == run["run_id"] and model.batch_id not in seen_batches and
                {r.link_id for r in model.samples} == expected_links and len(model.samples) == 24,
                "Invalid telemetry batch coverage")
        require(type(model.bin_index) is int and 0 <= model.bin_index < total_bins and
                model.bin_index not in telemetry_bins, "Invalid or duplicate telemetry bin")
        telemetry_bins.add(model.bin_index)
        seen_batches.add(model.batch_id)
        link_batches.append(body)
        links.extend(dict(r.model_dump(include=stored_link_columns), run_id=model.run_id,
                          batch_id=model.batch_id, sampled_at_utc=model.sampled_at_utc)
                     for r in model.samples)
    require(bool(link_batches), "No actual telemetry batches")
    for body in records(raw / "correlated_traffic.jsonl"):
        model = TrafficBatch.model_validate(body)
        require(model.run_id == run["run_id"], "Foreign traffic batch")
        traffic_batches.append(body)
        traffic.extend(dict(r.model_dump(), run_id=model.run_id) for r in model.rows)
    origin = utc(run["traffic_started_at_utc"])
    require(len(traffic) == 48 * active and bool(traffic_batches) and
            {(r["flow_group_id"], r["window_start_utc"]) for r in traffic} ==
            {(f, origin + timedelta(seconds=b)) for f in flow_set for b in range(active)},
            "Incomplete correlated traffic rows")
    def readback():
        with read_cursor() as cur:
            counts = {
                "demand_rows": compare_rows(cur, "demand_observations", run, demand, ("flow_group_id", "bin_index")),
                "link_rows": compare_rows(cur, "link_samples", run, links, ("batch_id", "link_id")),
                "traffic_rows": compare_rows(cur, "traffic_actual", run, traffic, ("flow_group_id", "window_start_utc")),
            }
        return counts
    before = readback()
    # Replay only records already confirmed in the database, without altering them.
    ack = {}
    for name, path, body in (("demand", "/v1/network/demand", original_demand[0]),
                             ("telemetry", "/v1/sdn/links", link_batches[0]),
                             ("traffic", "/v1/network/traffic", traffic_batches[0])):
        ack[name] = ack_count(network_http("POST", path, body), "inserted", {0})
    require(readback() == before, "Replay changed database read-back")
    return {**before, "telemetry_batches": len(link_batches),
            "expected_telemetry_bins": total_bins, "missing_telemetry_bins": sorted(set(range(total_bins)) - telemetry_bins),
            "traffic_rows_with_missing_measurements": sum(any(r[k] is None for k in ("sent_bytes", "received_bytes",
                "sent_packets", "received_packets")) for r in traffic), "replay_inserted": ack,
            "producer_payload_match": True, "duplicate_readback_unchanged": True}


def verify_control(run, topology, journal_file, sdn_http):
    """Read Data's canonical decisions/results; check actual routing read-back by version."""
    from data.ingestion.management_api import Decision, ApplyResult
    expected_groups = {r["flow_group_id"] for r in topology["flow_groups"]}
    acked = {}
    if Path(journal_file).exists():
        for event in records(journal_file):
            body = Decision.model_validate(event["decision"]).model_dump(mode="json")
            body["rows"].sort(key=lambda r: r["flow_group_id"])
            ack_count(event["ack"], "inserted", {0, 1})
            key = body["decision_batch_id"]
            require(key not in acked or acked[key] == body, "Decision ACK payload changed")
            acked[key] = body
    with read_cursor() as cur:
        cur.execute("SELECT * FROM public.decision_batches WHERE run_id=%s", (run["run_id"],))
        batches = cur.fetchall()
        require({r["decision_batch_id"] for r in batches} == acked.keys(),
                "Decision ACK journal and PostgreSQL batch IDs differ")
        cur.execute("SELECT count(*) AS n FROM public.ready_forecast_batches WHERE run_id=%s", (run["run_id"],))
        forecast_count = cur.fetchone()["n"]
        results = {}
        for row in batches:
            batch_id = row["decision_batch_id"]
            body = json.loads(bytes(row["request_payload"]))
            require(body == acked[batch_id], "Decision read-back content differs")
            require(len(body["rows"]) == 48 and {r["flow_group_id"] for r in body["rows"]} == expected_groups,
                    "DecisionBatch must cover all flows")
            if run["method_id"] in ("M1", "M2", "M3"):
                cur.execute("""SELECT count(*) AS n FROM public.ready_forecast_batches
                               WHERE run_id=%s AND forecast_batch_id=%s AND snapshot_id=%s""",
                            (run["run_id"], body["forecast_batch_id"], body["snapshot_id"]))
                require(cur.fetchone()["n"] == 1, "Decision not bound to READY forecast")
            require(row["response_payload"] is not None, "Unresolved ApplyResult in Data")
            result = ApplyResult.model_validate_json(bytes(row["response_payload"]))
            require(result.run_id == run["run_id"] and result.decision_batch_id == batch_id and
                    result.response_state_version == row["response_state_version"] and
                    result.response_status == row["response_status"], "ApplyResult context mismatch")
            require(len(result.rows) == 48 and {r.flow_group_id for r in result.rows} == expected_groups,
                    "ApplyResult must cover all flows")
            cur.execute("""SELECT flow_group_id, path_id, confirmed_at_utc FROM public.routing_state
                           WHERE run_id=%s AND state_version=%s""", (run["run_id"], result.response_state_version))
            routes = {r["flow_group_id"]: r for r in cur.fetchall()}
            require(routes.keys() == expected_groups, "Missing published routing version")
            for r in result.rows:
                require(routes[r.flow_group_id]["path_id"] == r.actual_path_id and
                        routes[r.flow_group_id]["confirmed_at_utc"] == r.verified_at_utc,
                        "ApplyResult differs from published routing state")
            no_op = all(r["old_path_id"] == r["proposed_path_id"] for r in body["rows"])
            if no_op:
                require(result.response_state_version == body["expected_state_version"] and
                        all(r.status == "KEPT" for r in result.rows), "No-op created routing changes")
            else:
                # Native ApplyResponse may contain only requested changes; Data expands
                # the result to all 48 flows using verified RoutingState.
                native = sdn_http("GET", "/apply-status?" + urlencode({"run_id": run["run_id"],
                                                                       "decision_batch_id": batch_id}))
                native = native.get("apply_response") or native
                require(native.get("run_id") == run["run_id"] and native.get("decision_batch_id") == batch_id
                        and native.get("status") == result.response_status
                        and native.get("state_version") == result.response_state_version,
                        "SDN ApplyResponse differs from Data ApplyResult")
                by_flow = {r.flow_group_id: r for r in result.rows}
                for r in native.get("results", []):
                    require(r["flow_group_id"] in by_flow and
                            r.get("actual_path_id") == by_flow[r["flow_group_id"]].actual_path_id,
                            "SDN actual path differs from Data ApplyResult")
            results[batch_id] = {"response": result.response_status, "state_version": result.response_state_version,
                                 "applied": sum(r.status == "APPLIED" for r in result.rows),
                                 "kept": sum(r.status == "KEPT" for r in result.rows),
                                 "rows": dict(Counter(r.status for r in result.rows)),
                                 "reasons": sorted({r.reason for r in result.rows if r.reason})}
        return {"ready_forecasts": forecast_count, "decision_batches": len(batches), "apply_results": results,
                "control_observed": bool(batches), "status": "VERIFIED" if batches else "NOT_OBSERVED"}


def verify_initial_routing(run, topology, state_version):
    initial = {r["flow_group_id"]: r["initial_path_id"] for r in topology["initial_paths"]}
    with read_cursor() as cur:
        cur.execute("""SELECT flow_group_id,path_id,verification_status FROM public.routing_state
                       WHERE run_id=%s AND state_version=%s""", (run["run_id"], state_version))
        actual = cur.fetchall()
        require(len(actual) == 48 and {r["flow_group_id"]: r["path_id"] for r in actual} == initial
                and all(r["verification_status"] == "VERIFIED" for r in actual),
                "Initial routing PostgreSQL read-back differs")
    return {"verified_rows": 48, "state_version": state_version}
