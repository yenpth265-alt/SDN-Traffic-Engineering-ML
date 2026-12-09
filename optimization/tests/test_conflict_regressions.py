from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from optimization.config_loader import load_optimization_config
from optimization.input_validator import validate_forecast
from optimization.planner import OptimizationController, run_planner
from optimization.service_client import OptimizationServiceClient
from optimization.load_estimator import load_topology_from_configs
from optimization.tests.test_optimization_sdn_contract import (
    _base_config, _build_forecast, _build_routing_state, _build_topology,
)


NOW = datetime(2026, 11, 26, 14, tzinfo=timezone.utc)


def test_native_topology_hash_is_preserved_for_sdn_apply():
    from sdn.controller.topology_registry import TopologyRegistry
    loaded = load_topology_from_configs("configs/network")
    registry = TopologyRegistry.from_bundle_file("configs/network/topology_bundle.json", csv_config_dir="configs/network")
    assert loaded["topology_hash"] == registry.topology_hash
    assert loaded["topology_version"] == registry.topology_version


@pytest.mark.parametrize("field", ["run_id", "snapshot_id"])
def test_missing_identifiers_never_generate_defaults(field):
    topology = _build_topology()
    forecast = _build_forecast(topology)
    del forecast[field]
    result = run_planner(forecast, _build_routing_state(topology), [.95], _base_config(0),
                         topology_override=topology, now_utc=NOW)
    assert result["status"] == "MISSING_CONTEXT"
    assert "decision_batch" not in result


def test_h1_rejects_five_second_utc_window():
    topology = _build_topology()
    forecast = _build_forecast(topology)
    forecast.update(delta_s=1, forecast_start=NOW.isoformat(),
                    forecast_end=(NOW + timedelta(seconds=5)).isoformat())
    ok, status, _ = validate_forecast(forecast, topology["F"], expected_horizon=1, now_utc=NOW,
                                     apply_deadline_utc=(NOW + timedelta(seconds=4)).isoformat())
    assert not ok and status == "INVALID_FORECAST_WINDOW"


def test_pending_apply_is_not_overwritten_and_corruption_fails_closed(tmp_path):
    path = tmp_path / "pending.json"
    client = OptimizationServiceClient(None, "http://data", "http://sdn", journal_path=path)
    first = {"run_id": "run", "decision_batch_id": "first"}
    client._save_pending_journal(apply_request=first)
    before = path.read_bytes()
    for request in ({"run_id": "run", "decision_batch_id": "second"},
                    {**first, "changes": ["different"]}):
        with pytest.raises(RuntimeError, match="Outstanding apply"):
            client._save_pending_journal(apply_request=request)
        assert path.read_bytes() == before
    path.write_text("corrupt")
    with pytest.raises(RuntimeError, match="unreadable"):
        client._save_pending_journal(apply_request=first)


def test_native_sdn_job_envelope_waits_until_wrapped_apply_response(tmp_path, monkeypatch):
    client = OptimizationServiceClient(None, "http://data", "http://sdn", apply_poll_interval_sec=0,
                                       apply_max_polls=3, journal_path=tmp_path / "pending.json")
    final = {"run_id": "run", "decision_batch_id": "batch", "status": "APPLIED", "results": []}
    replies = iter([
        (202, {"http_status": "ACCEPTED", "job_state": "IN_PROGRESS", "poll_url": "/apply-status"}),
        (200, {"http_status": "ACCEPTED", "job_state": "IN_PROGRESS", "apply_response": None}),
        (200, {"http_status": "FINALIZED", "job_state": "FINALIZED", "apply_response": final}),
    ])
    monkeypatch.setattr(client, "_request_json_with_status", lambda *a, **kw: next(replies))
    assert client.post_apply_request_to_sdn({"run_id": "run", "decision_batch_id": "batch"}) == final


def test_run_hash_is_distinct_from_optimizer_hash(tmp_path):
    cfg_file = tmp_path / "optimization.yaml"
    cfg_file.write_text("config_hash: run-network-hash\nB: 0\n")
    cfg = load_optimization_config(cfg_file)
    assert cfg["config_hash"] == "run-network-hash"
    assert cfg["optimizer_config_hash"].startswith("sha256:")
    topology = _build_topology()
    forecast, routing = _build_forecast(topology), _build_routing_state(topology)
    forecast["config_hash"] = routing["config_hash"] = "run-network-hash"
    result = run_planner(forecast, routing, [.95] * 3, cfg, topology_override=topology,
                         now_utc=NOW, apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat(),
                         tick_id="7")
    assert result["status"] == "KEPT"
    opt = result["decision_batch"]["optimizer_result"]
    assert opt["config_hash"] == "run-network-hash"
    assert opt["optimizer_config_hash"] == cfg["optimizer_config_hash"] != opt["config_hash"]


def test_frozen_model_bytes_and_horizon_are_verified(tmp_path):
    selected = Path("configs/ml/selected.yaml").resolve()
    cfg_file = tmp_path / "optimizer.yaml"
    cfg_file.write_text(yaml.safe_dump({"ml_deployment_config": str(selected), "H": 5}))
    with pytest.raises(ValueError, match="H differs"):
        load_optimization_config(cfg_file)
    deployment = yaml.safe_load(selected.read_text())
    deployment["artifact_dir"] = str((selected.parent / deployment["artifact_dir"]).resolve())
    deployment["model_sha256"] = "0" * 64
    corrupt = tmp_path / "selected.yaml"
    corrupt.write_text(yaml.safe_dump(deployment))
    cfg_file.write_text(yaml.safe_dump({"ml_deployment_config": str(corrupt)}))
    with pytest.raises(ValueError, match="model_sha256 mismatch"):
        load_optimization_config(cfg_file)


def _kept_inputs():
    topology = _build_topology()
    return topology, _build_forecast(topology), _build_routing_state(topology)


def test_missing_tick_id_never_generates_default():
    # Data khóa control_ticks theo (run_id, tick_id); "tick_default" sẽ va chạm giữa các tick.
    topology, forecast, routing = _kept_inputs()
    result = run_planner(forecast, routing, [.95], _base_config(0), topology_override=topology,
                         now_utc=NOW, apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())
    assert result["status"] == "MISSING_CONTEXT"
    assert "decision_batch" not in result


def test_no_trigger_records_trigger_evidence_and_never_calls_sdn():
    topology, forecast, routing = _kept_inputs()
    ctrl = OptimizationController(dict(_base_config(4), N=3), topology_override=topology)
    res = ctrl.step(0.95, forecast, routing, now_utc=NOW, tick_id="1",
                    apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())
    assert res["status"] == res["reason"] == "NO_TRIGGER"
    assert "apply_request" not in res and "decision_batch" not in res
    assert res["trigger"]["U_current"] == 0.95
    assert res["trigger"]["consecutive_above_TH"] == 1 and res["trigger"]["N"] == 3
    audit = ctrl.get_audit_records()[-1]
    assert audit["trigger"] == res["trigger"]
    assert audit["optimizer_config_hash"] == ctrl.config["optimizer_config_hash"]


@pytest.mark.parametrize("solver_status", ["Infeasible", "Not Solved", "NoSolver"])
def test_solver_failure_is_kept_with_fixed_reason_code(monkeypatch, solver_status):
    import optimization.planner as planner
    monkeypatch.setattr(planner, "solve_model", lambda *a, **kw: (solver_status, 0.0, 0.0, {}, {}, 1.0))
    topology, forecast, routing = _kept_inputs()
    result = run_planner(forecast, routing, [.95], _base_config(4), topology_override=topology,
                         now_utc=NOW, tick_id="3",
                         apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())
    assert result["status"] == "KEPT" and result["reason"] == "NO_SOLUTION"
    assert result["apply_request"] is None
    opt = result["decision_batch"]["optimizer_result"]
    assert opt["reason"] == "NO_SOLUTION" and opt["solver_status"] == solver_status
    assert all(not row["changed"] for row in result["decision_batch"]["rows"])


def test_f08_timeout_keeps_existing_routes_and_is_audited():
    topology, forecast, routing = _kept_inputs()
    controller = OptimizationController(
        dict(_base_config(4), N=1), topology_override=topology, test_only_solver_timeout=True,
    )
    result = controller.step(.95, forecast, routing, now_utc=NOW, tick_id="3",
                             apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())
    assert result["status"] == "KEPT"
    assert result["reason"] == "NO_SOLUTION"
    assert result["apply_request"] is None
    assert all(not row["changed"] for row in result["decision_batch"]["rows"])
    audit = controller.get_audit_records()[-1]
    assert audit["solver_status"] == "Timeout"
    assert audit["changed_flows_count"] == 0


def test_post_solve_invalid_keeps_bounded_reason_and_detail(monkeypatch):
    import optimization.planner as planner
    topology, forecast, routing = _kept_inputs()
    monkeypatch.setattr(planner, "solve_model", lambda *a, **kw: ("Optimal", 0.1, 0.1, {}, {}, 1.0))
    monkeypatch.setattr(planner, "validate_post_solve_solution",
                        lambda **kw: (False, "x" * 1000, {}))
    result = run_planner(forecast, routing, [.95], _base_config(4), topology_override=topology,
                         now_utc=NOW, tick_id="4",
                         apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())
    assert result["status"] == "KEPT" and result["reason"] == "INVALID_RESULT"
    assert result["decision_batch"]["optimizer_result"]["reason"] == "INVALID_RESULT"
    assert result["reason_detail"] == "x" * 1000


_FIXTURES = Path("optimization/fixtures")


@pytest.mark.parametrize("name", ["wire/apply_request_reroute.json", "apply_request_reroute.json",
                                  "sdn_v14/apply_request_b_flows.json"])
def test_apply_fixtures_pass_strict_sdn_contract(name):
    # G0-02: fixture phải dùng flow/path canonical để SDN v1.4 chấp nhận nguyên dạng.
    import json
    from sdn.schemas.apply_models import ApplyRequest
    payload = json.loads((_FIXTURES / name).read_text(encoding="utf-8"))
    request = ApplyRequest.from_dict(payload)
    assert 1 <= len(request.changes) <= 4


@pytest.mark.parametrize("name", ["wire/decision_batch_wire_reroute.json", "wire/decision_batch_wire_zero_b.json",
                                  "sdn_v14/decision_batch_48_flows.json", "sdn_v14/decision_batch_b0_kept.json"])
def test_decision_fixtures_pass_data_contract(name):
    import json
    psycopg2 = pytest.importorskip("psycopg2")  # noqa: F841 - Data API module imports it
    from data.ingestion.management_api import Decision
    from optimization.result_serializer import build_decision_wire_payload
    payload = json.loads((_FIXTURES / name).read_text(encoding="utf-8"))
    wire = payload if name.startswith("wire/") else build_decision_wire_payload(payload)
    decision = Decision.model_validate(wire)
    assert len(decision.rows) == 48 and isinstance(wire["tick_id"], str)
    opt = wire["optimizer_result"]
    if name.startswith("wire/"):
        assert opt["config_hash"] != opt["optimizer_config_hash"]


def _feasible_run(monkeypatch, **cfg_overrides):
    import optimization.planner as planner
    topology, forecast, routing = _kept_inputs()
    first, second = topology["F"][0], topology["F"][1]

    def fake_solve(*a, **kw):
        x_vals = {f: {p: 0 for p in topology["P"][f]} for f in topology["F"]}
        for f in topology["F"]:
            x_vals[f][topology["P"][f][0]] = 1
        return "Feasible", 0.5, 0.5, {f: 0 for f in topology["F"]}, x_vals, 1.0

    monkeypatch.setattr(planner, "solve_model", fake_solve)
    monkeypatch.setattr(planner, "validate_post_solve_solution",
                        lambda **kw: (True, "OK", {f: topology["P"][f][0] for f in topology["F"]}))
    cfg = dict(_base_config(4), **cfg_overrides)
    return run_planner(forecast, routing, [.95], cfg, topology_override=topology, now_utc=NOW, tick_id="9",
                       apply_deadline_utc=(NOW + timedelta(milliseconds=900)).isoformat())


def test_d07_feasible_is_accepted_by_default_and_post_checked(monkeypatch):
    result = _feasible_run(monkeypatch)
    # Nghiệm Feasible đi tiếp qua hậu kiểm; không đổi tuyến nên kết thúc NO_EFFECTIVE_CHANGE/NO_IMPROVEMENT.
    assert result["status"] == "KEPT" and result["reason"] in ("NO_IMPROVEMENT", "NO_EFFECTIVE_CHANGE")
    assert result["decision_batch"]["optimizer_result"]["solver_status"] == "Feasible"


@pytest.mark.parametrize("overrides, detail", [
    ({"accept_feasible": False}, "FEASIBLE_NOT_ACCEPTED"),
    ({"max_gap": 0.01}, "FEASIBLE_GAP_UNKNOWN"),
])
def test_d07_feasible_policy_fails_closed(monkeypatch, overrides, detail):
    result = _feasible_run(monkeypatch, **overrides)
    assert result["status"] == "KEPT" and result["reason"] == "NO_SOLUTION"
    assert result["reason_detail"].startswith(detail)
    assert result["apply_request"] is None


def test_d07_cbc_time_limited_incumbent_is_reported_feasible():
    import pulp
    import optimization.solver.solver as solver

    class _Var:
        def __init__(self, value):
            self.varValue = value

    class _TimeLimitedProb:
        objective = _Var(0.5)

        def solve(self, *a, **kw):
            # CBC: status 1 ("Optimal") nhưng sol_status = nghiệm nguyên khả thi khi chạm time limit.
            self.status, self.sol_status = 1, pulp.LpSolutionIntegerFeasible

    flows, paths = ["0x103"], {"0x103": ["0x103_P1", "0x103_P2"]}
    x = {"0x103": {"0x103_P1": _Var(1), "0x103_P2": _Var(0)}}
    status = solver.solve_model(_TimeLimitedProb(), x, {"0x103": _Var(0)}, _Var(0.5), flows, paths, 200)[0]
    assert status == "Feasible"


def test_d06_reason_codes_are_fixed_and_bounded():
    from optimization.planner import DECISION_REASON_CODES
    assert "NO_IMPROVEMENT" in DECISION_REASON_CODES and "BELOW_IMPROVEMENT" not in DECISION_REASON_CODES
    assert all(code.isupper() and len(code) <= 256 for code in DECISION_REASON_CODES)


def test_tc_o04_hysteresis_uses_absolute_improvement():
    from optimization.routing_policies.solution_validator import check_hysteresis

    assert check_hysteresis(0.625, 0.5625, 1, 0.0625)
    assert not check_hysteresis(0.625, 0.57, 1, 0.0625)
    assert not check_hysteresis(0.625, 0.5625, 0, 0.0625)
