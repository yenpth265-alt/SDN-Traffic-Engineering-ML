"""Runner fault cases with a deterministic clock and real on-disk journals."""
from datetime import timedelta
import json
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from integration.orchestration.control_journal import DecisionJournal, JournaledOptimizationClient
from integration.orchestration.ml_delivery import MLReceiptClient
from integration.orchestration.runner import ClosedLoopRunner, DurableAudit
from integration.tests.test_orchestration import NOW, run_info
from ml.inference.online import DataApiClient, DataApiError
from optimization.service_client import OptimizationServiceClient


class Lab:
    def __init__(self, path, *, h=1, measurement=3, offset=-61):
        self.now = NOW + timedelta(seconds=offset)
        self.run = run_info()
        self.run.update(method_id="M0", lookback_bins=1, horizon_bins=h, measurement_s=measurement)
        self.run["manifest"]["phases"] = {"drain_seconds": 1}
        self.events, self.patches = [], []
        self.remote_status = "running"
        self.lose_event_ack = False
        self.lose_status_ack = False
        self.recover_calls = 0
        self.routing_gate = True
        self.audit = DurableAudit(path / "audit.sqlite3", "run", self.data, self.clock)
        self.optimizer = SimpleNamespace(journal_path=path / "pending-apply.json",
            recover_pending_apply=self.recover, get_routing_state=self.routing)
        self.runner = ClosedLoopRunner(self.run, self.data, self.sdn, None, self.optimizer, self.audit, None,
            clock=self.clock, monotonic=lambda: self.now.timestamp(), sleep=self.sleep,
            drain_timeout_s=.15)

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += timedelta(seconds=seconds)

    def data(self, method, path, body=None):
        if path == "/health/ready":
            return {"status": "ready"}
        if method == "GET":
            return {"manifest": self.run["manifest"], "status": self.remote_status}
        if method == "PATCH":
            self.patches.append(body["status"])
            changed = self.remote_status != body["status"]
            self.remote_status = body["status"]
            if self.lose_status_ack:
                self.lose_status_ack = False
                raise OSError("ACK lost")
            return {"updated": int(changed)}
        if "/events/runner" in path:
            self.events.append(body)
            if self.lose_event_ack and body["event_type"] == "CONTROL_TICK":
                self.lose_event_ack = False
                raise OSError("ACK lost")
        return {"inserted": 1}

    def sdn(self, *args):
        return {"run_id": "run", "config_version": "v1.0", "topology_hash": "a" * 64,
                "sdn_readiness": {"ready": True, "connected_switch_count": 6, "verified_flow_count": 48,
                                  "reconcile_required": False, "idempotency_store_durable": True,
                                  "demand_ledger_durable": True},
                "data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True}}

    def routing(self, **kwargs):
        return {"data_sync_gate": {"optimization_tick_eligible": self.routing_gate}}

    def recover(self, **kwargs):
        self.recover_calls += 1


def test_lifecycle_waits_for_origins_and_records_one_outcome_per_tick(tmp_path):
    lab = Lab(tmp_path)
    lab.lose_event_ack = True
    assert lab.runner.execute()["status"] == "ok"
    phase = {event["detail"]["phase"]: event["detail"] for event in lab.events
             if event["event_type"] == "RUN_PHASE"}
    assert list(phase) == ["INITIALIZATION", "WARM_UP", "MEASUREMENT", "DRAIN", "FINALIZATION"]
    assert phase["WARM_UP"]["entered_at_utc"] == phase["WARM_UP"]["planned_at_utc"]
    assert phase["MEASUREMENT"]["entered_at_utc"] == phase["MEASUREMENT"]["planned_at_utc"]
    assert [r["status"] for r in lab.audit.outcomes()] == ["SKIPPED_WARMUP", "STATIC", "STATIC"]
    duplicate = [e for e in lab.events if e["event_type"] == "CONTROL_TICK" and e["detail"]["cutoff"] == 0]
    assert len(duplicate) == 2 and duplicate[0] == duplicate[1]
    assert len({e["event_id"] for e in lab.events if e["event_type"] == "CONTROL_TICK"}) == 3
    status = json.loads(lab.runner.status_path.read_text())
    assert status["execution_status"] == "FINALIZED" and status["ticks_recorded"] == 3
    assert status["data_status_confirmed"] is True and status["pass_system"] is False


def test_h5_late_audit_never_includes_out_of_horizon_ticks(tmp_path):
    lab = Lab(tmp_path, h=5, measurement=6, offset=6)
    assert lab.runner.execute()["status"] == "ok"
    assert [(r["cutoff"], r["status"]) for r in lab.audit.outcomes()] == [(0, "SKIPPED_LATE"), (1, "SKIPPED_LATE")]


def test_interrupted_tick_is_not_reissued(tmp_path):
    lab = Lab(tmp_path, offset=0)
    lab.audit.start_tick(1, {"cutoff": 1, "correlation_id": "run:1", "stage": "APPLY"})
    assert lab.runner.tick(1)["status"] == "SKIPPED_INTERRUPTED"
    assert lab.runner.tick(1)["status"] == "SKIPPED_INTERRUPTED"
    assert len(lab.audit.outcomes()) == 1


def test_pending_apply_is_polled_not_replaced_and_prevents_ok(tmp_path):
    lab = Lab(tmp_path, offset=0)
    lab.optimizer.journal_path.write_text('{"decision_batch_id":"original"}')
    assert lab.runner.execute()["status"] == "failed"
    assert lab.recover_calls >= 1
    assert lab.optimizer.journal_path.read_text() == '{"decision_batch_id":"original"}'
    status = json.loads(lab.runner.status_path.read_text())
    assert status["pending_apply"] and status["data_status"] == "failed"


def test_transient_drain_errors_retry_same_pending(tmp_path):
    lab = Lab(tmp_path, offset=0)
    lab.optimizer.journal_path.touch()
    def recover(**kwargs):
        lab.recover_calls += 1
        if lab.recover_calls == 1:
            raise OSError("unavailable")
        lab.optimizer.journal_path.unlink()
    lab.optimizer.recover_pending_apply = recover
    assert lab.runner.execute()["status"] == "ok"
    assert lab.recover_calls == 2


def test_lost_terminal_ack_replays_only_original_intent(tmp_path):
    lab = Lab(tmp_path, offset=0)
    lab.lose_status_ack = True
    with pytest.raises(OSError):
        lab.runner.execute()
    checkpoint = json.loads(lab.runner.status_path.read_text())
    assert checkpoint["execution_status"] == "FINALIZATION_PENDING"
    assert checkpoint["intended_data_status"] == lab.remote_status == "ok"
    assert lab.runner.recover_finalization()["status"] == "ok"
    assert lab.patches == ["ok", "ok"]
    assert len([e for e in lab.events if e["event_type"] == "RUN_FINISHED"]) == 1
    with pytest.raises(ValueError, match="Existing execution"):
        lab.runner.execute()


def decision(batch="d", *, new="p"):
    return {"run_id":"run", "decision_batch_id":batch, "tick_id":"30",
            "tick_at_utc":"2026-11-28T00:00:30Z", "snapshot_id":"snap",
            "forecast_batch_id":"fc", "expected_state_version":1,
            "apply_deadline_utc":"2026-11-28T00:00:31Z", "optimizer_result":{},
            "rows":[{"flow_group_id":"f", "old_path_id":"p", "proposed_path_id":new}]}


def no_op_result(batch="d"):
    return {"run_id":"run", "decision_batch_id":batch, "response_status":"APPLIED",
            "response_state_version":1, "completed_at_utc":"2026-11-28T00:00:30Z",
            "rows":[{"flow_group_id":"f", "actual_path_id":"p", "status":"KEPT",
                     "verified_at_utc":"2026-11-28T00:00:30Z"}]}


def test_decision_lost_ack_readback_then_exact_replay(tmp_path):
    body = decision()
    calls = []
    def data(method, path):
        calls.append((method, path))
        return {"request_payload": body, "response_payload": no_op_result()}
    journal = DecisionJournal(tmp_path / "decisions.db", "run", data)
    journal.freeze(body)
    with pytest.raises(ValueError, match="Unresolved"):
        journal.freeze(decision("different"))
    journal = DecisionJournal(journal.filename, "run", data)
    def replay(wire):
        calls.append(("POST", wire))
        return {"inserted": 0}
    assert journal.reconcile(replay)[0]["decision_batch_id"] == "d"
    assert calls[0][0] == "GET" and calls[1][0] == "POST"
    assert not journal.pending()
    journal.export_acks(tmp_path / "decision-acks.jsonl")
    ack = json.loads((tmp_path / "decision-acks.jsonl").read_text())
    assert ack["ack"] == {"inserted": 0}


def test_unknown_decision_commit_never_triggers_replay(tmp_path):
    def missing(*args):
        raise HTTPError("http://local", 404, "not found", {}, None)
    journal = DecisionJournal(tmp_path / "decisions.db", "run", missing)
    journal.freeze(decision(new="q"))
    assert journal.reconcile(lambda wire: pytest.fail("must not replay absent decision")) == []
    assert journal.pending() == ["d"]


def test_changed_decision_ack_without_result_blocks_next_decision(tmp_path):
    body = decision(new="q")
    journal = DecisionJournal(tmp_path / "decisions.db", "run",
        lambda *a: {"request_payload":body, "response_payload":None})
    journal.freeze(body)
    journal.acknowledge("d", {"inserted":1})
    assert journal.reconcile(lambda wire: pytest.fail("ACK already known")) == []
    assert journal.pending() == ["d"]
    with pytest.raises(ValueError, match="Unresolved"):
        journal.freeze(decision("d2"))


def test_decision_and_apply_deadline_guard_no_new_post(tmp_path, monkeypatch):
    client = JournaledOptimizationClient(None, "http://data", "http://sdn", max_retries=0,
                                         journal_path=tmp_path / "apply.json")
    client.decision_journal = DecisionJournal(tmp_path / "decisions.db", "run", None)
    client.clock = lambda: NOW + timedelta(seconds=31)
    monkeypatch.setattr(OptimizationServiceClient, "post_decision_batch_to_data",
                        lambda *args: pytest.fail("deadline expired"))
    monkeypatch.setattr(OptimizationServiceClient, "post_apply_request_to_sdn",
                        lambda *args: pytest.fail("deadline expired"))
    with pytest.raises(ValueError, match="expired"):
        client.post_decision_batch_to_data(decision())
    with pytest.raises(ValueError, match="expired"):
        client.post_apply_request_to_sdn({"decision_batch_id":"d", "apply_deadline_utc":decision()["apply_deadline_utc"]})


def test_ml_event_lost_ack_replays_same_payload(tmp_path, monkeypatch):
    client = MLReceiptClient("http://data", max_retries=0)
    client.bind(tmp_path / "ml.db", "run")
    messages = []
    def send(self, *args):
        messages.append(args)
        if len(messages) == 1:
            raise DataApiError(None, "lost ACK", "POST", "http://data")
        return {"inserted": 0}
    monkeypatch.setattr(DataApiClient, "post_ml_event", send)
    with pytest.raises(DataApiError):
        client.post_ml_event("run", "e", "ML_FORECAST_PUBLISHED", {"snapshot_id":"s"}, NOW.isoformat())
    assert client.pending() == [{"kind":"event", "id":"e"}]
    assert client.reconcile(lambda *a: pytest.fail("not forecast")) == []
    assert messages[0] == messages[1]


def test_ml_forecast_unknown_commit_is_not_replayed(tmp_path, monkeypatch):
    client = MLReceiptClient("http://data", max_retries=0)
    client.bind(tmp_path / "ml.db", "run")
    body = {"run_id":"run", "forecast_batch_id":"fc", "snapshot_id":"s", "rows":[
        {"run_id":"run", "flow_group_id":"f", "issued_at":NOW.isoformat(),
         "forecast_start":30, "forecast_end":31, "predicted_mbps":1.0, "source":"rf"}]}
    posts = []
    def lost(self, body):
        posts.append(body)
        raise DataApiError(None, "lost ACK", "POST", "http://data")
    monkeypatch.setattr(DataApiClient, "post_forecast_batch", lost)
    with pytest.raises(DataApiError):
        client.post_forecast_batch(body)
    def missing(*args):
        raise RuntimeError("not READY")
    assert client.reconcile(missing) == [{"kind":"forecast", "id":"fc"}]
    assert len(posts) == 1
    monkeypatch.setattr(DataApiClient, "post_forecast_batch", lambda *a: {"inserted":0})
    assert client.reconcile(lambda *a: {"status":"READY", **body}) == []


def test_definitive_rejected_decision_requires_absent_readback_to_unblock(tmp_path):
    def missing(*args):
        raise HTTPError("http://local", 404, "not found", {}, None)
    journal = DecisionJournal(tmp_path / "decisions.db", "run", missing)
    journal.freeze(decision(new="q"))
    journal.reject_response("d", 409)
    result = journal.reconcile(lambda wire: pytest.fail("rejected decision must not be replayed"))
    assert result[0]["disposition"] == "REJECTED" and result[0]["http_status"] == 409
    assert journal.pending() == []
    journal.freeze(decision("new"))


def closed_loop_lab(tmp_path, *, late_snapshot=False, gate_closes=False):
    lab = Lab(tmp_path, offset=1)
    lab.run["method_id"] = "M3"
    groups = [f"f{i}" for i in range(48)]
    lab.runner.topology = {"flow_groups": [{"flow_group_id": g} for g in groups]}
    snapshot = {"run_id":"run", "snapshot_id":"snap", "quality_status":"VALID",
                "state_version":1, "config_hash":lab.run["config_hash"], "config_version":"v1.0",
                "topology_hash":lab.run["topology_id"], "topology_version":"v1.0",
                "cutoff_offset_s":1, "lookback_L":1,
                "history_cutoff_utc":"2026-11-28T00:00:01Z", "snapshot_as_of_utc":"2026-11-28T00:00:01Z"}
    batch = {"run_id":"run", "forecast_batch_id":"fc", "snapshot_id":"snap",
             "rows":[{"run_id":"run","flow_group_id":g,"forecast_start":1,"forecast_end":2,
                      "predicted_mbps":1.0, "issued_at":lab.clock().isoformat(),"source":"rf"} for g in groups]}
    calls = []
    def sdn(method, path, body):
        calls.append("snapshot")
        if late_snapshot:
            lab.sleep(1)
        return snapshot
    def data(*args):
        calls.append("snapshot_ack")
        return snapshot
    def forecast(*args, **kwargs):
        calls.append("forecast")
        return {"status":"OK","forecast_batch_id":"fc","inserted":48,"batch":batch}
    def ready(*args):
        calls.append("ready")
        return {"status":"READY", **batch}
    def routing(**kwargs):
        calls.append("routing")
        blocked = gate_closes and calls.count("routing") > 1
        return {"run_id":"run","state_version":1,"data_sync_gate":{
            "optimization_tick_eligible": not blocked,
            "optimization_tick_block_reason": "OVS_NOT_VERIFIED" if blocked else None,
            "data_acknowledged_state_version": 1,
            "ovs_reconcile_required": blocked}}
    def execute(**kwargs):
        calls.append("decision_apply")
        assert kwargs["tick_id"] == "1"
        assert kwargs["apply_deadline_utc"] == "2026-11-28T00:00:02.000000Z"
        return {"status":"APPLY_REQUESTED", "decision_batch": {"decision_batch_id":"d"},
                "apply_result":{"status":"APPLIED"}}
    def reconcile():
        if "decision_apply" in calls:
            calls.append("data_result_ack")
            return [{"decision_batch_id":"d","tick_id":"1","response_status":"APPLIED"}]
        return []
    lab.runner.sdn, lab.runner.data = sdn, data
    lab.runner.forecast_runner = SimpleNamespace(process_snapshot=forecast)
    lab.optimizer.get_forecast_batch = ready
    lab.optimizer.get_routing_state = routing
    lab.optimizer.execute_tick = execute
    lab.optimizer.reconcile_decisions = reconcile
    lab.runner.decision_journal = SimpleNamespace(pending=lambda: [])
    lab.runner.utilization = lambda now: 0.9
    return lab, calls


def test_closed_loop_orders_ready_decision_apply_and_data_ack(tmp_path):
    lab, calls = closed_loop_lab(tmp_path)
    assert lab.runner.tick(1)["status"] == "APPLY_REQUESTED"
    assert calls == ["routing", "snapshot", "snapshot_ack", "forecast", "ready",
                     "routing", "decision_apply", "data_result_ack"]
    tick = lab.audit.outcomes()[0]
    assert tick["correlation_id"] == "run:1" and tick["snapshot_id"] == "snap"
    assert tick["forecast_batch_id"] == "fc" and tick["decision_batch_id"] == "d"
    assert tick["data_ack"] == "VERIFIED" and tick["apply_status"] == "APPLIED"


@pytest.mark.parametrize("committed", [True, False])
def test_snapshot_ack_is_measured_and_bounded_before_forecast(tmp_path, committed):
    lab, calls = closed_loop_lab(tmp_path)
    budgets = []

    def read_ack(method, path, *, timeout_s):
        assert path.endswith("/snapshots/snap")
        budgets.append(timeout_s)
        lab.sleep(min(.03, timeout_s))
        if len(budgets) == 1 or not committed:
            raise HTTPError("http://local", 404, "not committed", {}, None)

    lab.runner.snapshot_ack_reader = read_ack
    result = lab.runner.tick(1)
    tick = lab.audit.outcomes()[0]
    assert budgets == sorted(budgets, reverse=True)
    assert all(0 < budget <= .2 for budget in budgets)
    assert tick["snapshot_ack"]["attempts"] == len(budgets)
    assert tick["snapshot_ack"]["http_ms"] > 0
    if committed:
        assert result["status"] == "APPLY_REQUESTED"
        assert tick["snapshot_ack"]["not_found"] == 1
        assert tick["optimization_remaining_ms"] < 1000
    else:
        assert result["status"] == "SKIPPED_TIMEOUT"
        assert tick["stage"] == "SNAPSHOT_DATA_ACK"
        assert "forecast" not in calls


def test_snapshot_uses_the_causal_as_of_from_readiness(tmp_path):
    lab, calls = closed_loop_lab(tmp_path)
    original_sdn = lab.runner.sdn

    def readiness(method, path, *, timeout_s):
        assert method == "GET" and path.endswith("?cutoff=1&lookback=1")
        assert 0 < timeout_s <= .2
        calls.append("history_readiness")
        return {"run_id": "run", "cutoff": 1, "lookback": 1,
                "as_of": lab.clock().isoformat(),
                "valid": 48 if calls.count("history_readiness") == 2 else 47}

    def snapshot(method, path, body):
        assert body["response_format"] == "summary"
        assert body["snapshot_as_of_utc"] == lab.clock().isoformat()
        result = original_sdn(method, path, body)
        return {**result, "snapshot_as_of_utc": body["snapshot_as_of_utc"],
                "expected_bin_count": 48, "valid_bin_count": 48}

    lab.runner.history_readiness, lab.runner.sdn = readiness, snapshot
    assert lab.runner.tick(1)["status"] == "APPLY_REQUESTED"
    assert calls[:4] == ["routing", "history_readiness", "history_readiness", "snapshot"]


def test_unreleased_demand_never_closes_an_incomplete_snapshot(tmp_path):
    lab, calls = closed_loop_lab(tmp_path)
    lab.runner.history_readiness = lambda *args, **kwargs: {
        "run_id": "run", "cutoff": 1, "lookback": 1, "valid": 47,
    }
    assert lab.runner.tick(1)["status"] == "SKIPPED_INCOMPLETE_HISTORY"
    assert calls == ["routing"]
    assert lab.audit.outcomes()[0]["history_valid"] == 47


def test_f03_stale_snapshot_is_audited_without_forecast_or_apply(tmp_path):
    lab, calls = closed_loop_lab(tmp_path)
    snapshot = lab.runner.sdn

    def stale_snapshot(*args):
        return dict(snapshot(*args), quality_status="STALE")

    lab.runner.sdn = stale_snapshot
    assert lab.runner.tick(1)["status"] == "SKIPPED_INVALID_SNAPSHOT"
    assert calls == ["routing", "snapshot", "snapshot_ack"]
    assert lab.audit.outcomes()[0]["snapshot_quality"] == "STALE"


def test_snapshot_consumes_deadline_no_forecast_or_apply(tmp_path):
    lab, calls = closed_loop_lab(tmp_path, late_snapshot=True)
    assert lab.runner.tick(1)["status"] == "SKIPPED_DEADLINE"
    assert calls == ["routing", "snapshot"]


def test_gate_rechecked_after_ready_no_decision_when_closed(tmp_path):
    lab, calls = closed_loop_lab(tmp_path, gate_closes=True)
    assert lab.runner.tick(1)["status"] == "SKIPPED_BACKPRESSURE"
    assert calls == ["routing", "snapshot", "snapshot_ack", "forecast", "ready", "routing"]
    gate = lab.audit.outcomes()[0]["routing_gate"]
    assert gate["optimization_tick_block_reason"] == "OVS_NOT_VERIFIED"
    assert gate["state_version"] == gate["data_acknowledged_state_version"] == 1
    assert gate["ovs_reconcile_required"] is True


def test_explicit_reconciliation_does_not_upgrade_failed_run(tmp_path):
    lab = Lab(tmp_path, offset=0)
    lab.optimizer.journal_path.touch()
    assert lab.runner.execute()["status"] == "failed"
    lab.optimizer.recover_pending_apply = lambda **kwargs: lab.optimizer.journal_path.unlink()
    result = lab.runner.reconcile_pending()
    assert result["recovery_state"] == "DRAINED" and result["pass_system"] is False
    assert lab.patches == ["failed"]
    status = json.loads(lab.runner.status_path.read_text())
    assert status["data_status"] == "failed" and status["pending_apply"] is False


def test_reconcile_never_accepts_conflicting_decision(tmp_path):
    journal = DecisionJournal(tmp_path / "decisions.db", "run",
        lambda *a: {"request_payload":decision(new="wrong"), "response_payload":no_op_result()})
    journal.freeze(decision())
    with pytest.raises(ValueError, match="changed frozen"):
        journal.reconcile(lambda wire: pytest.fail("mismatched payload"))
    assert journal.pending() == ["d"]


def test_forecast_422_with_absent_ready_does_not_retry_post(tmp_path, monkeypatch):
    client = MLReceiptClient("http://data", max_retries=0)
    client.bind(tmp_path / "ml.db", "run")
    body = {"run_id":"run", "forecast_batch_id":"fc", "snapshot_id":"s", "rows":[
        {"run_id":"run", "flow_group_id":"f", "issued_at":NOW.isoformat(),
         "forecast_start":30, "forecast_end":31, "predicted_mbps":1.0, "source":"rf"}]}
    sent = []
    def reject(self, body):
        sent.append(body)
        raise DataApiError(422, "invalid", "POST", "http://data")
    monkeypatch.setattr(DataApiClient, "post_forecast_batch", reject)
    with pytest.raises(DataApiError):
        client.post_forecast_batch(body)
    def absent(*args):
        raise RuntimeError("not READY") from HTTPError("http://local", 404, "not found", {}, None)
    assert client.reconcile(absent) == []
    assert len(sent) == 1
