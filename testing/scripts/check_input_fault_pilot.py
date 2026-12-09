"""Verify F01/F03 on the isolated native pilot using the Runner audit and PostgreSQL."""

import hashlib
import json
import os
from pathlib import Path

from integration.orchestration.readback import read_cursor
from integration.orchestration.run_manifest import read_json, require


def read_target(run_id, cutoff):
    with read_cursor() as cur:
        cur.execute("SELECT warmup_s FROM public.runs WHERE run_id = %s AND status = 'ok'", (run_id,))
        run = cur.fetchone()
        require(run is not None, "Expected a finalized PostgreSQL run")
        cutoff_bin = run["warmup_s"] + cutoff
        cur.execute("""
            SELECT snapshot_id, quality_status, payload_hash, payload,
                   extract(epoch FROM snapshot_as_of_utc - history_cutoff_utc)::float AS age_s
            FROM public.snapshots WHERE run_id = %s AND cutoff_bin = %s
        """, (run_id, cutoff_bin))
        snapshots = cur.fetchall()
        cur.execute("""
            SELECT count(*) FROM public.forecast_batches AS f
            JOIN public.snapshots AS s USING (run_id, snapshot_id)
            WHERE s.run_id = %s AND s.cutoff_bin = %s
        """, (run_id, cutoff_bin))
        forecast_count = cur.fetchone()["count"]
        cur.execute(
            "SELECT count(*) FROM public.decision_batches WHERE run_id = %s AND tick_id = %s",
            (run_id, str(cutoff)),
        )
        decision_count = cur.fetchone()["count"]
        cur.execute("""
            SELECT flow_group_id, bin_index, extract(epoch FROM available_at_utc - window_end_utc)::float AS delay_s
            FROM public.demand_observations WHERE run_id = %s AND bin_index = %s
            ORDER BY flow_group_id LIMIT 1
        """, (run_id, cutoff_bin - 1))
        demand = cur.fetchone()
    return snapshots, forecast_count, decision_count, demand


def verify(directory, expected_fault):
    evidence = read_json(directory / "launcher_evidence.json")
    manifest = read_json(directory / "manifest.json")
    state = read_json(directory / "execution_status.json")
    ticks = read_json(directory / "control_ticks.json")
    fault = evidence["input_fault"]
    cutoff = fault["target_cutoff"]
    run_id = manifest["run_id"]
    require(expected_fault in {"F01", "F03"} and fault["fault_id"] == expected_fault
            and cutoff == 35 and evidence["git_commit"] == os.environ["CANDIDATE"],
            "Input fault identity does not match the dispatched pilot")
    require(evidence["run_id"] == run_id and evidence["delivery_verified"]
            and evidence["run_status"] == "ok" and evidence["control"]["status"] == "VERIFIED"
            and state["execution_status"] == "FINALIZED"
            and not any(state.get(key) for key in ("pending_decisions", "pending_apply", "pending_audit",
                                                   "pending_ml", "network_delivery_pending")),
            "Native read-back or terminal state failed")
    target, = [tick for tick in ticks if tick["cutoff"] == cutoff]
    stages = {stage["name"] for stage in target["stages"]}
    require(not (stages & {"FORECAST", "FORECAST_READY", "OPTIMIZATION"})
            and not target.get("forecast_batch_id") and not target.get("decision_batch_id"),
            "A faulted tick reached Forecast or Optimization")
    resumed = next((tick["cutoff"] for tick in ticks if cutoff < tick["cutoff"] <= cutoff + 5
                    and tick.get("snapshot_quality") == "VALID"
                    and any(stage["name"] == "OPTIMIZATION" for stage in tick["stages"])), None)
    require(resumed is not None, "No subsequent valid tick reached Optimization")
    snapshots, forecast_count, decision_count, demand = read_target(run_id, cutoff)
    require(forecast_count == decision_count == 0, "PostgreSQL has a Forecast or Decision for the faulted tick")
    expected = manifest["lookback_bins"] * 48
    result = {"run_id": run_id, "fault_id": expected_fault, "target_cutoff": cutoff,
              "audit": target, "resumed_at_cutoff": resumed, "postgresql_forecasts": forecast_count,
              "postgresql_decisions": decision_count}
    if expected_fault == "F01":
        require(target["status"] == "SKIPPED_INCOMPLETE_HISTORY" and "HISTORY_READINESS" in stages
                and target["history_expected"] == expected and target["history_valid"] == expected - 1
                and "SNAPSHOT" not in stages and not snapshots
                and demand is not None and demand["delay_s"] >= 0.4,
                "F01 did not prove one withheld observation and a fail-closed tick")
        result.update(delayed_observation=dict(demand), postgresql_snapshots=0)
    else:
        require(target["status"] == "SKIPPED_INVALID_SNAPSHOT" and target["snapshot_quality"] == "STALE"
                and {"SNAPSHOT", "SNAPSHOT_DATA_ACK"} <= stages and len(snapshots) == 1,
                "F03 did not prove a stale Snapshot ACK and a fail-closed tick")
        snapshot = snapshots[0]
        payload = bytes(snapshot["payload"])
        sdn = json.loads(payload)["sdn"]
        require(snapshot["snapshot_id"] == target["snapshot_id"] and snapshot["quality_status"] == "STALE"
                and sdn["reason"] == "DATA_STALE" and sdn["valid_bin_count"] == expected
                and snapshot["payload_hash"] == hashlib.sha256(payload).hexdigest() and snapshot["age_s"] > 0,
                "F03 PostgreSQL payload does not match the native stale Snapshot")
        result.update(postgresql_snapshots=1, snapshot_id=snapshot["snapshot_id"], snapshot_reason=sdn["reason"],
                      snapshot_payload_sha256=snapshot["payload_hash"], snapshot_age_s=snapshot["age_s"],
                      simulated_stale_threshold_s=0.0)
    return result


if __name__ == "__main__":
    directory = Path("pilot_evidence")
    outcome = verify(directory, os.environ["PILOT_INPUT_FAULT"])
    rendered = json.dumps(outcome, indent=2) + "\n"
    (directory / "input_fault_verdict.json").write_text(rendered, encoding="utf-8")
    print(rendered, end="")
