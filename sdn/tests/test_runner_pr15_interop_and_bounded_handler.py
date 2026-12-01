"""
Phase 3 & 4 Regression Tests:
- SDN-AUD-001: Runner PR #15 (`integration/orchestration/launch_checks.py:verify_sdn`)
  end-to-end interoperability with custom `SDN_CONFIG_VERSION` and `SDN_CONFIG_HASH`.
- SDN-AUD-003: Bounded `DecisionHandler._registered_snapshots` FIFO retention.
"""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

from integration.orchestration.launch_checks import verify_sdn
from sdn.apps.ryu_s0_app import S0AppConfig, S0ControllerOrchestrator, S0ReadinessState
from sdn.controller.decision_handler import DecisionHandler, DecisionHandlerConfig
from sdn.controller.state_manager import StateManager
from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatcher
from sdn.flow_management.route_compiler import RouteCompiler
from sdn.flow_management.rule_installer import RuleInstaller
from sdn.flow_management.switch_driver import InMemorySwitchDriver
from sdn.monitoring.snapshot_creator import (
    MockReleasedDemandProvider,
    SnapshotCreator,
    SnapshotCreatorConfig,
)
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.schemas.snapshot_models import DemandObservationRecord, OriginRefs

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _wsgi_get(app: Any, path: str, token: str) -> tuple[int, dict[str, Any]]:
    qs = ""
    if "?" in path:
        path, qs = path.split("?", 1)
    status_box: dict[str, int] = {}

    def _start(status: str, headers: list[tuple[str, str]]) -> None:
        status_box["code"] = int(status.split(" ", 1)[0])

    env = {
        "REQUEST_METHOD": "GET",
        "PATH_INFO": path,
        "QUERY_STRING": qs,
        "HTTP_X_SDN_TOKEN": token,
        "wsgi.input": io.BytesIO(b""),
    }
    raw = b"".join(app(env, _start))
    return status_box["code"], json.loads(raw.decode("utf-8"))


def test_sdn_aud_001_runner_pr15_verify_sdn_with_custom_config_hash(
    tmp_path: Path, monkeypatch
) -> None:
    """
    Prove that `S0AppConfig.from_env()` propagates `SDN_CONFIG_VERSION` and `SDN_CONFIG_HASH`
    into StateManager, DecisionHandler, SnapshotCreator, and `GET /health` so Runner PR #15's
    `integration.orchestration.launch_checks.verify_sdn()` passes with any manifest config_hash.
    """
    custom_cfg_ver = "1.0"
    custom_cfg_hash = "a" * 64
    run_id = "run-pr15-interop-001"
    nb_tok = "test-nb-token"

    monkeypatch.setenv("SDN_RUN_ID", run_id)
    monkeypatch.setenv("SDN_CONFIG_VERSION", custom_cfg_ver)
    monkeypatch.setenv("SDN_CONFIG_HASH", custom_cfg_hash)
    monkeypatch.setenv("SDN_STRICT_INTEGRATION_PROFILE", "1")
    monkeypatch.setenv("SDN_DATA_API_MODE", "data_v1")
    monkeypatch.setenv("SDN_DEMAND_PROVIDER_MODE", "data_v1")
    monkeypatch.setenv("SDN_DATA_ENDPOINT_URL", "http://127.0.0.1:19999")
    monkeypatch.setenv("SDN_DATA_API_KEY", "test-sdn-key")
    monkeypatch.setenv("SDN_DATA_OUTBOX_DIR", str(tmp_path / "outbox"))
    monkeypatch.setenv("SDN_IDEMPOTENCY_DB_PATH", str(tmp_path / "idem.sqlite3"))
    monkeypatch.setenv("SDN_NORTHBOUND_ENABLE", "1")
    monkeypatch.setenv("SDN_NORTHBOUND_TOKEN", nb_tok)
    monkeypatch.setenv("SDN_DATA_AUTO_FLUSH", "0")
    monkeypatch.setenv("SDN_TOPOLOGY_BUNDLE_PATH", str(BUNDLE_PATH))
    monkeypatch.setenv("SDN_CSV_CONFIG_DIR", str(CSV_DIR))

    cfg = S0AppConfig.from_env()
    assert cfg.config_version == custom_cfg_ver
    assert cfg.config_hash == custom_cfg_hash

    orch = S0ControllerOrchestrator(cfg)
    orch._data_publisher._sender_fn = lambda u, p, h, t: (200, '{"inserted":1}')
    assert orch.state_manager.config.config_version == custom_cfg_ver
    assert orch.decision_handler.config.expected_config_hash == custom_cfg_hash
    assert orch._snapshot_creator._config.config_hash == custom_cfg_hash

    # Simulate 6 switches connected + 48/48 bootstrap verified + v2 ACKed in Data
    for sw in orch.topology.get_all_switches():
        orch.driver.register_datapath(type("DP", (), {"id": sw.dpid})())
    drv = InMemorySwitchDriver(orch.topology)
    comp = RouteCompiler(orch.topology, FlowMatcher(orch.topology))
    evs = RuleInstaller(comp, drv, RuleVerifier(comp, drv)).bootstrap_initial_paths(
        run_id, "2026-12-01T12:00:02Z"
    )
    rs1 = orch.state_manager.initialize_run(run_id, "2026-12-01T12:00:00Z", verification_evidences=None)
    orch._run_initialized = True
    orch._publish_routing_state_to_data(rs1, published_at_utc="2026-12-01T12:00:00Z")
    rs2 = orch.state_manager.reconcile_run_state(
        run_id, verified_evidences=evs, reconciled_at_utc="2026-12-01T12:00:02Z", reconciliation_id="boot"
    )
    orch._publish_routing_state_to_data(rs2, evidences=evs, published_at_utc="2026-12-01T12:00:02Z")
    orch._data_publisher.flush_pending()
    for fid, ev in evs.items():
        orch._cached_flow_evidences[fid] = ev
    orch._readiness_state = S0ReadinessState.VERIFIED

    app = orch.build_northbound_http_app()
    code_h, health = _wsgi_get(app, "/health", nb_tok)
    code_r, routing = _wsgi_get(app, f"/routing-state?run_id={run_id}", nb_tok)
    assert code_h == 200 and code_r == 200
    assert health["config_hash"] == custom_cfg_hash
    assert health["config_version"] == custom_cfg_ver

    # Directly invoke Runner PR #15's official verify_sdn()!
    topology_dict = json.loads(BUNDLE_PATH.read_text(encoding="utf-8"))
    run_dict = {
        "run_id": run_id,
        "config_version": custom_cfg_ver,
        "config_hash": custom_cfg_hash,
    }
    verified = verify_sdn(health, routing, run_dict, topology_dict)
    assert verified == {
        "connected_switches": 6,
        "verified_flows": 48,
        "state_version": 2,
        "sync_gate": True,
    }


def test_sdn_aud_003_decision_handler_registered_snapshots_bounded() -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    sm = StateManager(topo)
    evs = inst.bootstrap_initial_paths("run_bound", "2026-12-01T12:01:00Z")
    sm.initialize_run("run_bound", "2026-12-01T12:01:00Z", verification_evidences=evs)

    dh = DecisionHandler(
        topo,
        sm,
        inst,
        config=DecisionHandlerConfig(max_registered_snapshots=4),
    )
    dem = MockReleasedDemandProvider()
    origins = OriginRefs(
        run_started_at_utc="2026-12-01T11:59:55Z",
        traffic_started_at_utc="2026-12-01T12:00:00Z",
        measurement_started_at_utc="2026-12-01T12:01:00Z",
        warmup_s=60,
        delta_s=1,
    )
    fgs = [fg.flow_group_id for fg in topo.get_all_flow_groups()]
    obs = [
        DemandObservationRecord(
            run_id="run_bound",
            flow_group_id=fid,
            bin_index=b,
            window_start_utc=f"2026-12-01T12:01:{b:02d}Z",
            window_end_utc=f"2026-12-01T12:01:{b + 1:02d}Z",
            requested_mbps=1.0,
            released_at_utc=f"2026-12-01T12:01:{b + 1:02d}Z",
            available_at_utc=f"2026-12-01T12:01:{b + 1:02d}Z",
            release_record_id=f"r:{fid}:{b}",
        )
        for b in range(15)
        for fid in fgs
    ]
    dem.add_observations(obs)
    sc = SnapshotCreator(topo, sm, dem, SnapshotCreatorConfig(max_retained_closed_snapshots=4))
    sc.set_run_origin_refs("run_bound", origins)

    ids = []
    for c in range(5, 14):
        s = sc.create_snapshot("run_bound", cutoff=c, lookback_L=5, snapshot_as_of_utc=f"2026-12-01T12:01:{c:02d}Z")
        dh.register_snapshot(s)
        ids.append(s.snapshot_id)

    assert len(dh._registered_snapshots) == 4
    assert dh.get_registered_snapshot("run_bound", ids[0]) is None
    assert dh.get_registered_snapshot("run_bound", ids[-1]) is not None
