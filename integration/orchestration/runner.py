"""Sequential, deadline-aware Runner for already launched Network/Data/SDN processes."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import hashlib
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

import yaml

from integration.orchestration.context import OracleProvider, manifest_to_run, ready_forecast_context
from ml.common import require, stamp, utc
from ml.deployment import verify_deployment
from ml.inference.online import OnlineForecastRunner
from network.telemetry.counter_parser import MEASURED_COUNTER_STATUSES
from optimization.config_loader import load_optimization_config
from integration.orchestration.runtime_fault import runtimeFault
from optimization.planner import OptimizationController
from integration.orchestration.preflight import evaluate_sdn_health, NoRedirect
from integration.orchestration.run_manifest import SCHEMA, validate_plan
from integration.orchestration.network_delivery import prepare_network_delivery
from integration.orchestration.launch_checks import ack_count, verify_ready_rows, verify_registered
from integration.orchestration.control_journal import DecisionJournal, JournaledOptimizationClient, atomic_json
from integration.orchestration.ml_delivery import MLReceiptClient, canonical_forecast


class JsonHTTP:
    def __init__(self, base_url, headers, timeout_s=1):
        self.base_url, self.headers, self.timeout_s = base_url.rstrip("/"), headers, timeout_s
        self.opener = urllib.request.build_opener(NoRedirect())

    def __call__(self, method, path, body=None, *, timeout_s=None):
        data = None if body is None else json.dumps(body, allow_nan=False).encode()
        request = urllib.request.Request(self.base_url + path, data=data, method=method,
                                         headers={"Content-Type": "application/json", **self.headers})
        with self.opener.open(request, timeout=self.timeout_s if timeout_s is None else min(timeout_s, self.timeout_s)) as reply:
            return None if method == "HEAD" else json.load(reply)


@contextmanager
def exclusive_run(filename):
    """Hold an OS lock so two Runners cannot race on the same apply journal."""
    with open(filename, "a+b") as stream:
        stream.seek(0)
        stream.write(b"\0")
        stream.flush()
        stream.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def network_delivery_pending(directory, run_id):
    """Observe producer-owned journals; never rewrite an active sender's outbox."""
    directory = Path(directory)
    expected = [directory / f"demand_outbox_h{i}.jsonl" for i in range(1, 9)]
    expected += [directory / "telemetry_outbox.jsonl", directory / "traffic_outbox.jsonl"]
    if not all(path.exists() for path in expected):
        return True
    for path in expected:
        pending = {}
        try:
            for line in path.read_text(encoding="utf-8").splitlines():
                record = json.loads(line)
                key = record.get("event_id") or record.get("batch_id") or record.get("batch_key")
                if not isinstance(key, str) or not key:
                    return True
                if record.get("op") == "ack":
                    pending.pop(key, None)
                else:
                    payload = record.get("payload")
                    if not isinstance(payload, dict) or payload.get("run_id") != run_id:
                        return True
                    pending[key] = payload
        except (OSError, ValueError, TypeError, AttributeError):
            return True
        if pending:
            return True
    return False


class DurableAudit:
    """Durable event outbox and one outcome per planned measurement cutoff."""
    def __init__(self, filename, run_id, sender, clock):
        self.filename, self.run_id, self.sender, self.clock = Path(filename), run_id, sender, clock
        self.filename.parent.mkdir(parents=True, exist_ok=True)
        from contextlib import closing
        with closing(self.connect()) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY, payload TEXT NOT NULL, acked INTEGER NOT NULL DEFAULT 0)")
            db.execute("CREATE TABLE IF NOT EXISTS identity (run_id TEXT PRIMARY KEY)")
            bound = db.execute("SELECT run_id FROM identity").fetchone()
            if bound is None:
                require(not db.execute("SELECT 1 FROM audit LIMIT 1").fetchone(),
                        "Legacy audit requires manual recovery; do not replay its ticks")
                db.execute("INSERT INTO identity VALUES (?)", (run_id,))
            else:
                require(bound[0] == run_id, "Audit belongs to another run")
            db.execute("""CREATE TABLE IF NOT EXISTS ticks (
                cutoff INTEGER PRIMARY KEY, progress TEXT NOT NULL, outcome TEXT)""")
            db.execute("CREATE TABLE IF NOT EXISTS terminal (status TEXT NOT NULL)")

    def connect(self, durable=True):
        connection = sqlite3.connect(self.filename)
        # FULL cho bản ghi cần phục hồi; OFF cho checkpoint tiến trình trong tick (TC-I01).
        connection.execute("PRAGMA synchronous=FULL" if durable else "PRAGMA synchronous=OFF")
        return connection

    def _event(self, db, kind, detail):
        record_id = db.execute("INSERT INTO audit(payload) VALUES ('')").lastrowid
        payload = {"event_id": f"runner:{self.run_id}:{record_id}", "event_type": kind,
                   "event_at_utc": stamp(self.clock()), "detail": {"run_id": self.run_id, **detail}}
        db.execute("UPDATE audit SET payload=? WHERE id=?", (json.dumps(payload, allow_nan=False), record_id))
        return payload

    def record(self, kind, detail):
        from contextlib import closing
        with closing(self.connect()) as db, db:
            return self._event(db, kind, detail)

    def record_terminal(self, status):
        from contextlib import closing
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT status FROM terminal").fetchone()
            if old is None:
                db.execute("INSERT INTO terminal VALUES (?)", (status,))
                self._event(db, "RUN_FINISHED", {"status": status})
            else:
                require(old[0] == status, "Terminal intent cannot change")

    def start_tick(self, cutoff, detail):
        from contextlib import closing
        with closing(self.connect()) as db, db:
            old = db.execute("SELECT progress,outcome FROM ticks WHERE cutoff=?", (cutoff,)).fetchone()
            if old is not None:
                return json.loads(old[1]) if old[1] else {**json.loads(old[0]), "status": "SKIPPED_INTERRUPTED"}
            db.execute("INSERT INTO ticks(cutoff,progress) VALUES (?,?)",
                       (cutoff, json.dumps(detail, allow_nan=False)))
            return None

    def progress(self, cutoff, detail, durable=False):
        from contextlib import closing
        with closing(self.connect(durable)) as db, db:
            db.execute("UPDATE ticks SET progress=? WHERE cutoff=? AND outcome IS NULL",
                       (json.dumps(detail, allow_nan=False), cutoff))

    def finish_tick(self, cutoff, detail):
        from contextlib import closing
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT outcome FROM ticks WHERE cutoff=?", (cutoff,)).fetchone()
            require(old is not None, "Tick was not reserved")
            if old[0] is not None:
                return json.loads(old[0])
            db.execute("UPDATE ticks SET outcome=? WHERE cutoff=?", (json.dumps(detail, allow_nan=False), cutoff))
            self._event(db, "CONTROL_TICK", detail)
            return detail

    def outcomes(self):
        from contextlib import closing
        with closing(self.connect()) as db:
            return [json.loads(row[0]) for row in db.execute("SELECT outcome FROM ticks WHERE outcome IS NOT NULL ORDER BY cutoff")]

    def pending(self):
        from contextlib import closing
        with closing(self.connect()) as db:
            return db.execute("SELECT count(*) FROM audit WHERE acked=0").fetchone()[0]

    def flush(self, *, limit=None, deadline=None, monotonic=time.monotonic):
        from contextlib import closing
        with closing(self.connect()) as db:
            rows = db.execute("SELECT id,payload FROM audit WHERE acked=0 ORDER BY id LIMIT ?",
                              (-1 if limit is None else limit,)).fetchall()
        delivered = 0
        for record_id, raw in rows:
            if deadline is not None and monotonic() >= deadline:
                break
            reply = self.sender("POST", f"/v1/runs/{urllib.parse.quote(self.run_id, safe='')}/events/runner", json.loads(raw))
            ack_count(reply, "inserted", {0, 1})
            with closing(self.connect()) as db, db:
                db.execute("UPDATE audit SET acked=1 WHERE id=?", (record_id,))
            delivered += 1
        return delivered


def measured_utilization(filename, run_id, fabric_links, now, max_age_s=2):
    """Read Network's actual telemetry; require every directed fabric counter."""
    latest = None
    with Path(filename).open(encoding="utf-8") as stream:
        for line in stream:
            if not line.endswith("\n"):
                break  # A producer may still be writing the final record.
            batch = json.loads(line)
            if batch.get("run_id") == run_id:
                latest = batch
    require(latest is not None, "No telemetry for this run")
    age = (now - utc(latest["sampled_at_utc"])).total_seconds()
    require(0 <= age <= max_age_s, "Telemetry is stale or from the future")
    samples = [r for r in latest["samples"] if r["link_id"] in fabric_links]
    require(len(samples) == len(fabric_links) and {r["link_id"] for r in samples} == fabric_links,
            "Incomplete/duplicate fabric telemetry")
    values = [r.get("utilization") for r in samples]
    # Older fixtures without a status still carry explicitly measured utilization.
    require(all(row.get("counter_status", "OK") in MEASURED_COUNTER_STATUSES for row in samples)
            and all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values),
            "Invalid fabric counter measurement")
    return max(values)


class ClosedLoopRunner:
    def __init__(self, run, data, sdn, forecast_runner, optimizer, audit, utilization,
                 *, clock=lambda: datetime.now(timezone.utc), sleep=time.sleep,
                 snapshot_wait_s=.2, drain_timeout_s=10, forecast_timeout_ms=300,
                 oracle_provider=None, readiness_timeout_s=30, monotonic=time.monotonic):
        self.run_info, self.data, self.sdn = run, data, sdn
        self.forecast_runner, self.optimizer, self.audit = forecast_runner, optimizer, audit
        self.utilization, self.clock, self.sleep = utilization, clock, sleep
        self.snapshot_wait_s, self.drain_timeout_s = snapshot_wait_s, drain_timeout_s
        self.forecast_timeout_ms = forecast_timeout_ms
        self.oracle_provider, self.readiness_timeout_s = oracle_provider, readiness_timeout_s
        self.safe_run_id = urllib.parse.quote(run["run_id"], safe="")
        self.network_pending = lambda: False
        self.registered = False
        self.before_drain = lambda: None
        self.after_drain = lambda: None
        self.check_processes = lambda: None
        self.topology = None
        self.history_readiness = None
        self.snapshot_ack_reader = None
        self.monotonic = monotonic
        self.decision_journal = None
        self.ml_receipts = None
        self.status_path = audit.filename.parent / "execution_status.json"
        self.phase = "INITIALIZATION"
        self.finalization_attempted = False
        self.status = {"schema_version": "runner_execution_v1", "run_id": run["run_id"],
                       "git_commit": run.get("git_commit"), "config_hash": run["config_hash"],
                       "topology_hash": run["topology_id"],
                       "model_sha256": run["manifest"].get("model_sha256"),
                       "schedule_id": run.get("schedule_id"), "seed": run["manifest"].get("seed"),
                       "lookback_L": run["lookback_bins"], "horizon_H": run["horizon_bins"],
                       "origins": {k: run[k] for k in ("run_started_at_utc", "traffic_started_at_utc",
                                                       "measurement_started_at_utc")},
                       "pass_system": False, "data_status_confirmed": False}

    def preflight(self):
        require(self.data("GET", "/health/ready").get("status") == "ready", "Data not ready")
        ack = self.data("POST", "/v1/runs", self.run_info)
        require(type(ack.get("inserted")) is int and ack["inserted"] in (0, 1), "Invalid RunCreate ACK")
        if self.topology is not None:
            verify_registered(self.data, self.run_info, self.topology)
        self.registered = True
        deadline = self.monotonic() + self.readiness_timeout_s
        while True:
            self.check_processes()
            try:
                ready = self.sdn("GET", "/health")
                ok, reasons = evaluate_sdn_health(ready)
                if ok:
                    break
            except urllib.error.HTTPError as exc:
                if exc.code < 500:
                    raise
                reasons = [f"HTTP_{exc.code}"]
            except OSError as exc:
                reasons = [type(exc).__name__]
            require(self.monotonic() < deadline, "SDN not ready: " + "; ".join(reasons))
            self.sleep(.1)
        require(ready.get("run_id") == self.run_info["run_id"], "SDN is serving a different run")
        for key in ("config_version", "topology_version", "topology_hash"):
            expected = self.run_info["config_version"] if key == "config_version" else self.run_info["topology_id"] if key == "topology_hash" else self.run_info["manifest"].get("topology_version")
            if expected is not None:
                require(ready.get(key) == expected, f"SDN {key} mismatch")

    def checkpoint(self, **fields):
        self.status.update(fields, updated_at_utc=stamp(self.clock()))
        atomic_json(self.status_path, self.status)

    def enter_phase(self, phase, planned_at):
        self.phase = phase
        detail = {"phase": phase, "planned_at_utc": stamp(planned_at),
                  "entered_at_utc": stamp(self.clock())}
        self.audit.record("RUN_PHASE", detail)
        self.checkpoint(phase=phase, execution_status="RUNNING")

    def wait_until(self, target):
        while self.clock() < target:
            self.check_processes()
            # The target may pass during the process check; never sleep a negative time.
            self.sleep(max(0., min(.1, (target - self.clock()).total_seconds())))

    def recover(self):
        # Recovery only polls the original apply; it never submits a new apply.
        if self.optimizer.journal_path.exists():
            self.optimizer.recover_pending_apply(now_utc=self.clock())
        if self.decision_journal is not None:
            for item in self.optimizer.reconcile_decisions():
                correlation = f"{self.run_info['run_id']}:{item['tick_id']}"
                kind = "CONTROL_DECISION_REJECTED" if item.get("disposition") == "REJECTED" else "CONTROL_DATA_ACK"
                self.audit.record(kind, {"correlation_id": correlation, **item})
        return self.optimizer.journal_path.exists() or (
            self.decision_journal is not None and bool(self.decision_journal.pending()))

    def tick(self, cutoff):
        run = self.run_info
        origin = utc(run["measurement_started_at_utc"])
        require(type(cutoff) is int and 0 <= cutoff <= run["measurement_s"] - run["horizon_bins"],
                "Tick cutoff outside measurement horizon")
        deadline = origin + timedelta(seconds=cutoff + run["horizon_bins"])
        detail = {"cutoff": cutoff, "tick_id": str(cutoff), "correlation_id": f"{run['run_id']}:{cutoff}",
                  "planned_at_utc": stamp(origin + timedelta(seconds=cutoff)),
                  "apply_deadline_utc": stamp(deadline), "started_at_utc": stamp(self.clock()), "stages": []}
        old = self.audit.start_tick(cutoff, detail)
        if old is not None:
            return self.audit.finish_tick(cutoff, old)

        def stage(name, action, *, live=True):
            detail["stage"] = name
            self.audit.progress(cutoff, detail, durable=(name == "OPTIMIZATION"))
            if live and self.clock() >= deadline:
                raise TimeoutError("Tick deadline expired")
            start = self.monotonic()
            try:
                return action()
            finally:
                detail["stages"].append({"name": name, "elapsed_ms": round((self.monotonic() - start) * 1000, 3)})
                # The next stage's checkpoint or finish_tick persists this result.

        try:
            result = self._tick(cutoff, deadline, detail, stage)
        except (ValueError, RuntimeError, OSError) as exc:
            status = ("SKIPPED_DEADLINE" if self.clock() >= deadline else
                      "SKIPPED_TIMEOUT" if isinstance(exc, TimeoutError) else "SKIPPED_ERROR")
            result = {"status": status, "error_type": type(exc).__name__}
            if isinstance(exc, urllib.error.HTTPError):
                result["http_status"] = exc.code
            elif isinstance(exc.__cause__, urllib.error.HTTPError):
                result["http_status"] = exc.__cause__.code
            elif getattr(exc, "status_code", None) is not None:
                result["http_status"] = exc.status_code
        # Store only trace metadata; full payloads/ACKs stay in producer journals.
        outcome = {**detail, "status": result["status"], "finished_at_utc": stamp(self.clock())}
        for key in ("error_type", "http_status", "optimizer_status", "apply_status",
                    "decision_batch_id", "forecast_batch_id", "snapshot_id", "data_ack"):
            if key in result:
                outcome[key] = result[key]
        self.audit.finish_tick(cutoff, outcome)
        return result

    def wait_for_history(self, cutoff, deadline, detail):
        lookback = self.run_info["lookback_bins"]
        expected = len(self.topology["flow_groups"]) * lookback
        # H1 spends at most its initial 200 ms on release/ingest. Keep the
        # remainder available for snapshot, forecast and deadline-aware apply.
        cutoff_at = utc(self.run_info["measurement_started_at_utc"]) + timedelta(seconds=cutoff)
        stop_at = min(cutoff_at + timedelta(seconds=self.snapshot_wait_s), deadline)
        query = urllib.parse.urlencode({"cutoff": cutoff, "lookback": lookback})
        path = f"/v1/runs/{self.safe_run_id}/demand-history-readiness?{query}"
        while (remaining := (stop_at - self.clock()).total_seconds()) >= .01:
            reply = self.history_readiness("GET", path, timeout_s=remaining)
            require(reply["run_id"] == self.run_info["run_id"] and reply["cutoff"] == cutoff
                    and reply["lookback"] == lookback, "Demand readiness context mismatch")
            valid = reply["valid"]
            require(type(valid) is int and 0 <= valid <= expected, "Invalid demand readiness count")
            detail["history_valid"] = valid
            detail["history_expected"] = expected
            if valid == expected and self.clock() < stop_at:
                as_of = utc(reply["as_of"])
                require(cutoff_at <= as_of < deadline, "Demand readiness as_of outside tick")
                detail["snapshot_as_of_utc"] = reply["as_of"]
                return reply["as_of"]
            self.sleep(min(.005, max(0., (stop_at - self.clock()).total_seconds())))
        return None

    @staticmethod
    def routing_blocked(routing, detail):
        gate = routing.get("data_sync_gate", {})
        blocked = (gate.get("optimization_tick_eligible") is not True
                   or routing.get("in_flight_batch_id") or routing.get("reconcile_required"))
        if blocked:
            detail["routing_gate"] = {
                "state_version": routing.get("state_version"),
                "in_flight_batch_id": routing.get("in_flight_batch_id"),
                "reconcile_required": routing.get("reconcile_required"),
                **{key: gate.get(key) for key in (
                    "optimization_tick_block_reason", "data_acknowledged_state_version",
                    "ovs_reconcile_required", "data_reconcile_required", "pending_apply_audit_batches",
                )},
            }
        return bool(blocked)

    def _tick(self, cutoff, deadline, detail, stage):
        run = self.run_info
        if cutoff < run["lookback_bins"]:
            return {"status": "SKIPPED_WARMUP", "cutoff": cutoff}
        if run["method_id"] == "M0":
            return {"status": "STATIC", "cutoff": cutoff}
        if run["method_id"] == "M4":
            require(self.oracle_provider is not None, "M4 requires its declared oracle schedule")
        if stage("RECOVERY", self.recover):
            return {"status": "SKIPPED_IN_FLIGHT"}
        routing = stage("ROUTING_GATE", lambda: self.optimizer.get_routing_state(run_id=run["run_id"]))
        if self.routing_blocked(routing, detail):
            return {"status": "SKIPPED_BACKPRESSURE"}
        origins = {k: run[k] for k in ("run_started_at_utc", "traffic_started_at_utc", "measurement_started_at_utc")}
        origins.update(warmup_s=run["warmup_s"], delta_s=1)
        request = {"run_id": run["run_id"], "cutoff": cutoff,
                   "lookback_L": run["lookback_bins"], "origin_refs": origins}
        if self.history_readiness is not None:
            as_of = stage("HISTORY_READINESS", lambda: self.wait_for_history(cutoff, deadline, detail))
            if as_of is None:
                return {"status": "SKIPPED_INCOMPLETE_HISTORY"}
            request.update(snapshot_as_of_utc=as_of, response_format="summary")
        snapshot = stage("SNAPSHOT", lambda: self.sdn("POST", "/snapshots", request))
        snapshot_id = snapshot["snapshot_id"]
        detail.update(snapshot_id=snapshot_id, state_version=snapshot.get("state_version"),
                      snapshot_quality=snapshot.get("quality_status"))
        if self.topology is not None:
            require(snapshot.get("run_id") == run["run_id"] and snapshot.get("cutoff_offset_s") == cutoff and
                    snapshot.get("config_hash") == run["config_hash"] and
                    snapshot.get("topology_hash") == run["topology_id"], "Snapshot context mismatch")

        if self.history_readiness is not None:
            require(utc(snapshot["snapshot_as_of_utc"]) == utc(request["snapshot_as_of_utc"]),
                    "Snapshot as_of differs from confirmed readiness")
            expected = detail["history_expected"]
            if snapshot.get("quality_status") == "VALID":
                require(snapshot.get("valid_bin_count") == expected
                        and snapshot.get("expected_bin_count") == expected, "Snapshot history coverage mismatch")

        def wait_snapshot():
            wait_started = self.monotonic()
            path = f"/v1/runs/{self.safe_run_id}/snapshots/{urllib.parse.quote(snapshot_id, safe='')}"
            method = "HEAD" if self.history_readiness is not None else "GET"
            ack = {"attempts": 0, "not_found": 0, "http_ms": 0.0}
            detail["snapshot_ack"] = ack
            while (remaining := min(self.snapshot_wait_s - (self.monotonic() - wait_started),
                                    (deadline - self.clock()).total_seconds())) >= .001:
                started = self.monotonic()
                ack["attempts"] += 1
                try:
                    if self.snapshot_ack_reader is None:
                        self.data(method, path)
                    else:
                        self.snapshot_ack_reader(method, path, timeout_s=remaining)
                    return
                except urllib.error.HTTPError as exc:
                    if exc.code != 404:
                        raise
                    ack["not_found"] += 1
                finally:
                    ack["http_ms"] += round((self.monotonic() - started) * 1000, 3)
                pause = min(.003, self.snapshot_wait_s - (self.monotonic() - wait_started),
                            (deadline - self.clock()).total_seconds())
                if pause > 0:
                    self.sleep(pause)
            raise TimeoutError("Snapshot ACK wait expired")

        stage("SNAPSHOT_DATA_ACK", wait_snapshot)
        if snapshot.get("quality_status") != "VALID":
            return {"status": "SKIPPED_INVALID_SNAPSHOT"}
        if run["method_id"] == "M4":
            ready = stage("ORACLE", lambda: self.oracle_provider(run, snapshot, self.clock()))
        else:
            predicted = stage("FORECAST", lambda: self.forecast_runner.process_snapshot(
                run["run_id"], snapshot_id, forecast_timeout_ms=self.forecast_timeout_ms,
                fallback_policy="skip", emit_event=True, clock=self.clock))
            detail["forecast_batch_id"] = predicted.get("forecast_batch_id")
            detail["ml_event_delivery"] = predicted.get("audit", {}).get("event_delivery", {}).get("status")
            if predicted["status"] != "OK":
                return {"status": "SKIPPED_FORECAST", "forecast_batch_id": predicted.get("forecast_batch_id")}
            if self.topology is not None:
                detail["forecast_inserted"] = ack_count(predicted, "inserted", {0, 48 * run["horizon_bins"]})
            ready = stage("FORECAST_READY", lambda: self.optimizer.get_forecast_batch(run["run_id"], predicted["forecast_batch_id"]))
            if self.topology is not None:
                require(canonical_forecast(ready) == canonical_forecast(predicted["batch"]), "READY forecast payload mismatch")
        if self.topology is not None:
            verify_ready_rows(ready, run, self.topology, cutoff)
        routing = stage("ROUTING_RECHECK", lambda: self.optimizer.get_routing_state(run_id=run["run_id"]))
        if self.routing_blocked(routing, detail):
            return {"status": "SKIPPED_BACKPRESSURE"}
        now = self.clock()
        context = ready_forecast_context(ready, run, snapshot, routing, tick_at_utc=stamp(now))
        utilization = stage("TELEMETRY", lambda: self.utilization(self.clock()))

        def optimize():
            now = self.clock()
            apply_deadline = context["apply_deadline_utc"]
            detail["optimization_remaining_ms"] = round(
                (utc(apply_deadline) - now).total_seconds() * 1000, 3
            )
            return self.optimizer.execute_tick(
                u_current=utilization, forecast_data=context, routing_state=routing,
                now_utc=now, tick_id=str(cutoff), tick_at_utc=stamp(now),
                apply_deadline_utc=apply_deadline)

        def trace(name, info):
            detail["stages"].append({"name": name, **info})
            if info.get("decision_batch_id"):
                detail["decision_batch_id"] = info["decision_batch_id"]
            self.audit.progress(cutoff, detail, durable=True)

        if self.decision_journal is not None:
            self.optimizer.trace = trace
        try:
            result = stage("OPTIMIZATION", optimize)
        finally:
            if self.decision_journal is not None:
                self.optimizer.trace = None
        decision = result.get("decision_batch") or {}
        apply_result = result.get("apply_result") or {}
        detail.update(decision_batch_id=decision.get("decision_batch_id"),
                      optimizer_status=result["status"], apply_status=apply_result.get("status"))
        if self.decision_journal is not None:
            if self.optimizer.journal_path.exists():
                return {"status": "PENDING_APPLY", "optimizer_status": result["status"],
                        "apply_status": apply_result.get("status")}
            if stage("VERIFY_DATA_ACK", self.recover, live=False):
                return {"status": "PENDING_DATA_ACK", "optimizer_status": result["status"],
                        "apply_status": apply_result.get("status")}
            if decision:
                detail["data_ack"] = "VERIFIED"
        return result

    def skip(self, cutoff, reason):
        origin = utc(self.run_info["measurement_started_at_utc"])
        detail = {"cutoff": cutoff, "tick_id": str(cutoff),
                  "correlation_id": f"{self.run_info['run_id']}:{cutoff}",
                  "planned_at_utc": stamp(origin + timedelta(seconds=cutoff)),
                  "recorded_at_utc": stamp(self.clock()), "status": reason}
        old = self.audit.start_tick(cutoff, detail)
        return self.audit.finish_tick(cutoff, old or detail)

    def execute(self):
        run = self.run_info
        origin = utc(run["measurement_started_at_utc"])
        traffic = utc(run["traffic_started_at_utc"])
        end = origin + timedelta(seconds=run["measurement_s"])
        finish = end + timedelta(seconds=run["manifest"].get("phases", {}).get("drain_seconds", 10))
        count = max(0, run["measurement_s"] - run["horizon_bins"] + 1)
        next_cutoff, failed, fatal = 0, False, None
        require(not self.status_path.exists(), "Existing execution checkpoint; reconcile it, do not start a fresh run")
        try:
            self.enter_phase("INITIALIZATION", utc(run["run_started_at_utc"]))
            self.preflight()
            self.wait_until(traffic)
            self.enter_phase("WARM_UP", traffic)
            self.wait_until(origin)
            self.enter_phase("MEASUREMENT", origin)
            while next_cutoff < count:
                self.check_processes()
                now = self.clock()
                elapsed = math.floor((now - origin).total_seconds())
                if elapsed < next_cutoff:
                    self.wait_until(origin + timedelta(seconds=next_cutoff))
                    continue
                while next_cutoff < min(elapsed, count):
                    self.skip(next_cutoff, "SKIPPED_LATE")
                    next_cutoff += 1
                if next_cutoff >= count:
                    break
                self.tick(next_cutoff)
                next_cutoff += 1
                # Delivery failures never change the already durable tick outcome.
                # Bound the audit work to the next scheduled cutoff.
                budget = max(0, (origin + timedelta(seconds=next_cutoff) - self.clock()).total_seconds())
                try:
                    self.audit.flush(deadline=self.monotonic() + budget, monotonic=self.monotonic)
                except (ValueError, RuntimeError, OSError):
                    pass  # the original event remains unacked; drain retries it
            self.wait_until(end)
            self.enter_phase("DRAIN", end)
            self.wait_until(finish)
            self.before_drain()
        except BaseException as exc:
            failed, fatal = True, exc
            self.audit.record("RUN_ERROR", {"phase": self.phase, "error_type": type(exc).__name__})
            if self.registered:
                for cutoff in range(next_cutoff, count):
                    self.skip(cutoff, "SKIPPED_RUN_FAILED")

        if self.registered:
            try:
                if self.phase != "DRAIN":
                    self.enter_phase("DRAIN", end)
                self.drain()
                if not failed:
                    self.after_drain()
            except Exception as exc:
                failed = True
                self.audit.record("DRAIN_FAILED", {"error_type": type(exc).__name__})
            self.enter_phase("FINALIZATION", finish)
            terminal = "failed" if failed else "ok"
            outcomes = self.audit.outcomes()
            counts = {}
            for item in outcomes:
                counts[item["status"]] = counts.get(item["status"], 0) + 1
            self.checkpoint(execution_status="FINALIZATION_PENDING", intended_data_status=terminal,
                            ticks_expected=count, ticks_recorded=len(outcomes), tick_status_counts=counts,
                            ticks_excluded_horizon_tail=run["measurement_s"] - count,
                            pending_decisions=self.decision_journal.pending() if self.decision_journal else [],
                            pending_apply=self.optimizer.journal_path.exists(), pending_audit=self.audit.pending(),
                            pending_ml=self.ml_receipts.pending() if self.ml_receipts else [],
                            network_delivery_pending=self.network_pending())
            self.finalization_attempted = True
            try:
                self.finalize(terminal)
            except Exception as exc:
                # Never change an uncertain terminal status to the opposite value.
                self.checkpoint(execution_status="FINALIZATION_PENDING", pending_audit=self.audit.pending(),
                                finalization_error_type=type(exc).__name__)
                if fatal is None:
                    fatal = exc
                failed = True
        else:
            self.audit.record("RUN_START_FAILED", {"status": "failed"})
            self.checkpoint(execution_status="START_FAILED", pending_audit=self.audit.pending())
            failed = True
        if fatal is not None:
            raise fatal
        return {"run_id": run["run_id"], "status": "failed" if failed else "ok"}

    def finalize(self, terminal):
        self.audit.record_terminal(terminal)
        self.flush_final_audit()
        ack_count(self.data("PATCH", f"/v1/runs/{self.safe_run_id}/status", {"status": terminal}),
                  "updated", {0, 1})
        if self.topology is not None:
            require(self.data("GET", f"/v1/runs/{self.safe_run_id}")["status"] == terminal,
                    "Terminal status read-back failed")
        self.checkpoint(execution_status="FINALIZED", data_status=terminal,
                        data_status_confirmed=True, pending_audit=0)

    def recovery_checkpoint(self):
        previous = json.loads(self.status_path.read_text(encoding="utf-8"))
        for key in ("run_id", "git_commit", "config_hash", "topology_hash", "origins"):
            require(previous[key] == self.status[key], "Recovery checkpoint identity mismatch")
        actual = self.data("GET", f"/v1/runs/{self.safe_run_id}")
        require(actual.get("manifest") == self.run_info["manifest"], "Data run identity mismatch")
        self.status = previous
        return actual

    def reconcile_pending(self):
        """Explicit bounded recovery without starting traffic, new ticks or apply."""
        actual = self.recovery_checkpoint()
        self.audit.record("RUN_RECOVERY", {"requested": "RECONCILE_PENDING"})
        try:
            self.drain()
            state = "DRAINED"
        except TimeoutError:
            state = "UNRESOLVED"
        self.checkpoint(recovery_state=state,
                        pending_decisions=self.decision_journal.pending() if self.decision_journal else [],
                        pending_apply=self.optimizer.journal_path.exists(),
                        pending_ml=self.ml_receipts.pending() if self.ml_receipts else [],
                        pending_audit=self.audit.pending(), network_delivery_pending=self.network_pending())
        # Reconciliation does not upgrade a failed/unknown run or change Data status.
        return {"run_id": self.run_info["run_id"], "recovery_state": state,
                "run_status": actual.get("status"), "pass_system": False}

    def recover_finalization(self):
        """Explicit recovery on the original run only; never re-open ticks."""
        actual = self.recovery_checkpoint()
        previous = self.status
        require(previous["execution_status"] == "FINALIZATION_PENDING",
                "Only a pending finalization can be retried; orphaned runs require QA reconciliation")
        terminal = previous["intended_data_status"]
        require(terminal in ("ok", "failed"), "Invalid terminal intent")
        require(actual.get("status") in ("running", terminal), "Data terminal status mismatch")
        if terminal == "ok":
            require(not self.optimizer.journal_path.exists() and
                    (self.decision_journal is None or not self.decision_journal.pending()) and
                    (self.ml_receipts is None or not self.ml_receipts.pending()),
                    "Unresolved batch prevents ok finalization")
        self.status = previous
        self.finalization_attempted = True
        self.finalize(terminal)
        return {"run_id": self.run_info["run_id"], "status": terminal}

    def flush_final_audit(self):
        deadline = self.monotonic() + self.drain_timeout_s
        while self.audit.pending():
            try:
                self.audit.flush(deadline=deadline, monotonic=self.monotonic)
            except (ValueError, RuntimeError, OSError):
                pass
            if self.audit.pending():
                if self.monotonic() >= deadline:
                    raise TimeoutError("Runner audit not ACKed before finalization")
                self.sleep(.05)

    def drain(self):
        deadline = self.monotonic() + self.drain_timeout_s
        while self.monotonic() < deadline:
            try:
                pending_control = self.recover()
                pending_ml = (self.ml_receipts.reconcile(self.optimizer.get_forecast_batch)
                              if self.ml_receipts is not None else [])
                self.audit.flush(deadline=deadline, monotonic=self.monotonic)
                state = self.optimizer.get_routing_state(run_id=self.run_info["run_id"])
                if (not pending_control and not pending_ml and not self.audit.pending()
                        and state.get("data_sync_gate", {}).get("optimization_tick_eligible") is True
                        and not state.get("in_flight_batch_id") and not state.get("reconcile_required")
                        and not self.network_pending()):
                    return
            except (ValueError, RuntimeError, OSError):
                # Bounded retries of reads and immutable audit deliveries only.
                pass
            self.sleep(.05)
        raise TimeoutError("Pending apply/Data delivery did not drain; durable evidence is retained")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--profile", type=Path, default=Path("configs/experiments/runtime.yaml"))
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--execute", action="store_true")
    modes.add_argument("--recover-finalization", action="store_true")
    modes.add_argument("--reconcile-pending", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    profile = yaml.safe_load(args.profile.read_text(encoding="utf-8"))
    if args.recover_finalization or args.reconcile_pending:
        require(manifest.get("schema_version") == SCHEMA, "Recovery requires a bound v1 manifest")
    if manifest.get("schema_version") == SCHEMA:
        require(manifest.get("origin_state") == "LAUNCHER_UTC", "Bind real UTC origins before Runner")
        require(validate_plan(Path.cwd(), manifest) == profile, "Use manifest-bound runtime profile")
        if args.execute or args.recover_finalization or args.reconcile_pending:
            require(manifest["execution_mode"] == "integration", "Only integration may execute closed loop")
            d = manifest["delivery"]
            prepare_network_delivery("integration", profile["data_base_url"],
                                     d["release_url"], d["telemetry_url"], os.environ)
            require(manifest["git_commit"] == subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                    "Manifest Git checkout mismatch")
    require(profile["first_tick_policy"] == "wait_for_measurement_history" and profile["fallback_policy"] == "skip",
            "This Runner profile supports waiting for complete measurement history and skipping invalid ticks")
    selected = verify_deployment(profile["ml_deployment_config"])
    topology = json.loads(Path(profile["network_config_dir"], "topology_bundle.json").read_bytes())
    network = yaml.safe_load(Path(profile["network_config_dir"], "config.yaml").read_text(encoding="utf-8"))
    run = manifest_to_run(manifest, topology, selected,
                          git_commit=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                          config_version=network["config_version"])
    if not (args.execute or args.recover_finalization or args.reconcile_pending):
        print(json.dumps(run, indent=2))
        return
    runner, state_dir = build_runner(run, profile, topology)
    with exclusive_run(state_dir / "runner.lock"):
        if args.recover_finalization:
            result = runner.recover_finalization()
        elif args.reconcile_pending:
            result = runner.reconcile_pending()
        else:
            result = runner.execute()
    print(json.dumps(result))
    if args.reconcile_pending:
        if result["recovery_state"] != "DRAINED":
            raise SystemExit(1)
    elif result["status"] != "ok":
        raise SystemExit(1)


def build_runner(run, profile, topology, *, client_type=JournaledOptimizationClient):
    """Share exactly the same closed-loop construction with the native launcher."""
    clock = lambda: datetime.now(timezone.utc)
    state_dir = Path(profile["state_dir"]) / hashlib.sha256(run["run_id"].encode()).hexdigest()
    state_dir.mkdir(parents=True, exist_ok=True)
    data = JsonHTTP(profile["data_base_url"], {"X-API-Key": os.environ["SDN_RUNNER_KEY"]}, profile["http_timeout_s"])
    reader = JsonHTTP(profile["data_base_url"], {"X-API-Key": os.environ["SDN_READER_KEY"]}, profile["http_timeout_s"])
    def data_access(method, path, body=None):
        return reader(method, path, body) if "/snapshots/" in path else data(method, path, body)
    sdn = JsonHTTP(profile["sdn_base_url"], {"X-SDN-Token": os.environ["SDN_NORTHBOUND_TOKEN"]}, profile["http_timeout_s"])
    config = load_optimization_config(profile["optimization_config"])
    runtime_fault = runtimeFault(os.environ)  # test-only lane; {} unless explicitly enabled
    if "deadline_ms" in runtime_fault:
        config["deadline_ms"] = runtime_fault["deadline_ms"]  # hashes were fixed before this point
    config.update(run_id=run["run_id"], config_hash=run["config_hash"], config_version=run["config_version"],
                  audit_log_path=str(state_dir / "optimizer.jsonl"))
    client = client_type(
        OptimizationController(config, test_only_solver_timeout=runtime_fault.get("fault_id") == "F08"),
        profile["data_base_url"], profile["sdn_base_url"],
        data_api_key=os.environ["SDN_OPTIMIZATION_KEY"], sdn_api_key=os.environ["SDN_NORTHBOUND_TOKEN"],
        sdn_auth_header="X-SDN-Token", sdn_auth_scheme="", timeout_sec=profile["http_timeout_s"],
        sdn_apply_endpoint="/apply?async=1", max_retries=0, apply_max_polls=profile["apply_max_polls"],
        journal_path=state_dir / "pending-apply.json")
    decision_journal = DecisionJournal(state_dir / "decisions.sqlite3", run["run_id"], data)
    client.decision_journal = decision_journal
    ml_client = MLReceiptClient(profile["data_base_url"], timeout_s=profile["http_timeout_s"], max_retries=0)
    ml_client.bind(state_dir / "ml-receipts.sqlite3", run["run_id"])
    forecasts = (OnlineForecastRunner(profile["ml_deployment_config"], ml_client, replay_db=state_dir / "ml.sqlite3")
                 if run["method_id"] in ("M1", "M2", "M3") else None)
    oracle = OracleProvider(run, run["manifest"]["schedule_file"]) if run["method_id"] == "M4" else None
    fabric = {r["link_id"] for r in topology["links"] if r["is_fabric"]}
    audit = DurableAudit(state_dir / "audit.sqlite3", run["run_id"], data, clock)
    runner = ClosedLoopRunner(run, data_access, sdn, forecasts, client, audit,
        lambda now: measured_utilization(profile["telemetry_jsonl"], run["run_id"], fabric, now),
        clock=clock, snapshot_wait_s=profile["snapshot_wait_s"], drain_timeout_s=profile["drain_timeout_s"],
        forecast_timeout_ms=runtime_fault.get("forecast_timeout_ms", profile["forecast_timeout_ms"]),
        oracle_provider=oracle)
    runner.runtime_fault = runtime_fault or None
    runner.network_pending = lambda: network_delivery_pending(profile["network_outbox_dir"], run["run_id"])
    runner.topology = topology
    runner.history_readiness = data
    runner.snapshot_ack_reader = reader
    runner.decision_journal = decision_journal
    if forecasts is not None:
        ml_client.replay_journal = forecasts.journal
        runner.ml_receipts = ml_client
    return runner, state_dir


if __name__ == "__main__":
    main()
