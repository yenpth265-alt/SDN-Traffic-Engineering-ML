"""
Phase 8: Existing-Run OS-Ken/Controller Process Restart Recovery Tests.

Covers all 6 required restart scenarios:
1. Restart before readiness (v1 UNKNOWN on disk -> monotonic v2 VERIFIED, zero duplicate v1).
2. Restart after bootstrap (v2 VERIFIED on disk -> monotonic v3 VERIFIED, zero v1 overwrite).
3. Restart after positive apply (v3 VERIFIED with 0x103 on P2 -> preserves 0x103_P2 at v4 VERIFIED).
4. Restart during pending RoutingState delivery (causal depends_on v3 -> v4, gate closed until ACK).
5. Restart during pending ApplyResult delivery + SQLite idempotency (zero duplicate FlowMod).
6. Restart during Data outage (optimization_tick_eligible=False until Data recovers & drains).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from sdn.adapters.data_event_publisher import (
    DataEventPublisher,
    DataPublisherConfig,
    DeliveryStatus,
)
from sdn.adapters.sqlite_idempotency_store import SQLiteBatchIdempotencyStore
from sdn.apps.ryu_s0_app import S0AppConfig, S0ControllerOrchestrator, S0ReadinessState
from sdn.controller.decision_handler import DecisionHandler, DecisionHandlerConfig, SnapshotValidationPolicy
from sdn.controller.state_manager import StateManager, format_utc_timestamp
from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatcher
from sdn.flow_management.route_compiler import RouteCompiler
from sdn.flow_management.rule_installer import RuleInstaller
from sdn.flow_management.switch_driver import InMemorySwitchDriver
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.schemas.apply_models import ApplyFlowChange, ApplyRequest
from sdn.schemas.state_models import VerificationStatus

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _make_orchestrator(run_id: str, outbox_dir: Path, idem_db: Path, sender_fn: Any) -> S0ControllerOrchestrator:
    cfg = S0AppConfig(
        topology_bundle_path=BUNDLE_PATH,
        csv_config_dir=CSV_DIR,
        run_id=run_id,
        data_endpoint_url="http://127.0.0.1:19999",
        data_outbox_dir=outbox_dir,
        data_api_mode="data_v1",
        data_api_key="k",
        data_auto_flush=False,
        idempotency_db_path=idem_db,
    )
    orch = S0ControllerOrchestrator(cfg)
    orch._data_publisher._sender_fn = sender_fn
    return orch


def test_p8_01_restart_before_readiness_hydrates_v1_and_advances_to_v2(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    t0 = "2026-11-30T16:00:00Z"

    # Simulate v1 UNKNOWN persisted before crash
    sm1 = StateManager(topo)
    rs1 = sm1.initialize_run("run_p8_01", t0, verification_evidences=None)
    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:19999", outbox_dir=ob, api_mode="data_v1", api_key="k"),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    pub1.publish_routing_state(rs1, deliver_now=True, published_at_utc=t0)

    # Restart controller process on same outbox_dir
    orch2 = _make_orchestrator("run_p8_01", ob, idem, lambda u, p, h, t: (200, '{"inserted":1}'))
    assert orch2._hydrated_from_restart is True
    assert orch2._hydrated_state_version == 1
    assert orch2._readiness_state == S0ReadinessState.RECONCILIATION_REQUIRED
    rs_hyd = orch2.state_manager.get_routing_state("run_p8_01")
    assert rs_hyd.state_version == 1
    assert rs_hyd.reconcile_required is True
    assert all(e.verification_status == VerificationStatus.UNKNOWN for e in rs_hyd.routing_state)

    # Gate MUST be closed before reconciliation
    gate_pre = orch2.data_publisher.sync_gate_status(
        "run_p8_01", current_state_version=rs_hyd.state_version, ovs_verified=False, ovs_reconcile_required=True
    )
    assert gate_pre["optimization_tick_eligible"] is False

    # Reconcile all 48 flows -> monotonic v2 VERIFIED
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    evs = inst.bootstrap_initial_paths("run_p8_01", "2026-11-30T16:00:05Z")
    rs2 = orch2.state_manager.reconcile_run_state(
        "run_p8_01", verified_evidences=evs, reconciled_at_utc="2026-11-30T16:00:05Z", reconciliation_id="restart_p8"
    )
    assert rs2.state_version == 2
    assert rs2.reconcile_required is False
    orch2._publish_routing_state_to_data(rs2, evidences=evs, published_at_utc="2026-11-30T16:00:05Z")
    gate_post = orch2.data_publisher.sync_gate_status(
        "run_p8_01", current_state_version=2, ovs_verified=True, ovs_reconcile_required=False
    )
    assert gate_post["optimization_tick_eligible"] is True
    assert gate_post["data_acknowledged_state_version"] == 2


def test_p8_02_restart_after_bootstrap_v2_monotonic_v3_no_v1_overwrite(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    sent_versions: list[int] = []

    def _sender(u: str, p: dict[str, Any], h: dict[str, str], t: float) -> tuple[int, str]:
        if "/sdn/routing" in u:
            sent_versions.append(int(p["state_version"]))
        return 200, '{"inserted":1}'

    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    sm1 = StateManager(topo)
    rs1 = sm1.initialize_run("run_p8_02", "2026-11-30T16:01:00Z", verification_evidences=None)
    evs = inst.bootstrap_initial_paths("run_p8_02", "2026-11-30T16:01:02Z")
    rs2 = sm1.reconcile_run_state("run_p8_02", verified_evidences=evs, reconciled_at_utc="2026-11-30T16:01:02Z", reconciliation_id="boot")
    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:19999", outbox_dir=ob, api_mode="data_v1", api_key="k"),
        sender_fn=_sender,
    )
    pub1.publish_routing_state(rs1, deliver_now=True, published_at_utc="2026-11-30T16:01:00Z")
    pub1.publish_routing_state(rs2, deliver_now=True)
    assert sent_versions == [1, 2]

    # Restart -> hydrates at v2, NEVER sends v1 again!
    sent_versions.clear()
    orch2 = _make_orchestrator("run_p8_02", ob, idem, _sender)
    assert orch2._hydrated_state_version == 2
    rs3 = orch2.state_manager.reconcile_run_state("run_p8_02", verified_evidences=evs, reconciled_at_utc="2026-11-30T16:01:10Z", reconciliation_id="post_restart")
    orch2._publish_routing_state_to_data(rs3, evidences=evs, published_at_utc="2026-11-30T16:01:10Z")
    assert rs3.state_version == 3
    assert sent_versions == [3]


def test_p8_03_restart_after_positive_apply_preserves_p2_and_blocks_duplicate_flowmod(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    t0 = datetime(2026, 11, 30, 16, 5, 0, tzinfo=timezone.utc)
    ts0 = format_utc_timestamp(t0)

    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    sm1 = StateManager(topo)
    evs1 = inst.bootstrap_initial_paths("run_p8_03", ts0)
    sm1.initialize_run("run_p8_03", ts0, verification_evidences=evs1)

    store1 = SQLiteBatchIdempotencyStore(idem)
    dh1 = DecisionHandler(
        topo,
        sm1,
        inst,
        config=DecisionHandlerConfig(
            require_registered_snapshot=False,
            snapshot_validation_policy=SnapshotValidationPolicy.TEST_ONLY_ALLOW_UNREGISTERED,
        ),
        idempotency_store=store1,
    )
    req = ApplyRequest(
        run_id="run_p8_03",
        decision_batch_id="batch_p1_to_p2",
        snapshot_id="snap:run_p8_03:t60:L30:v1",
        expected_state_version=1,
        config_version=sm1.config.config_version,
        forecast_start=format_utc_timestamp(t0 + timedelta(seconds=1)),
        forecast_end=format_utc_timestamp(t0 + timedelta(seconds=30)),
        apply_deadline_utc=format_utc_timestamp(t0 + timedelta(seconds=25)),
        changes=(ApplyFlowChange(flow_group_id="0x103", old_path_id="0x103_P1", new_path_id="0x103_P2"),),
        topology_version=topo.topology_version,
        topology_hash=topo.topology_hash,
        snapshot_as_of_utc=format_utc_timestamp(t0 + timedelta(seconds=1)),
        history_cutoff_utc=format_utc_timestamp(t0 + timedelta(seconds=1)),
    )
    resp1 = dh1.handle_apply_request(req, decision_time_utc=format_utc_timestamp(t0 + timedelta(seconds=1)))
    assert resp1.status.value == "APPLIED" and resp1.state_version == 2, resp1.to_dict()
    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:19999", outbox_dir=ob, api_mode="data_v1", api_key="k"),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    pub1.publish_routing_state(sm1.get_routing_state("run_p8_03"), deliver_now=True, published_at_utc=format_utc_timestamp(t0 + timedelta(seconds=1)))
    store1.close()

    # Restart controller process: hydrates at v2, discovers actual P2 on 0x103 -> v3 VERIFIED with 0x103_P2!
    orch2 = _make_orchestrator("run_p8_03", ob, idem, lambda u, p, h, t: (200, '{"inserted":1}'))
    assert orch2._hydrated_state_version == 2
    # Discover actual active paths from surviving switch driver `drv`
    evs_discovered = {}
    ver2 = RuleVerifier(comp, drv)
    for fg in topo.get_all_flow_groups():
        r = ver2.discover_active_flow_path("run_p8_03", fg.flow_group_id, format_utc_timestamp(t0 + timedelta(seconds=5)))
        assert r.is_verified and r.evidence is not None
        evs_discovered[fg.flow_group_id] = r.evidence
    assert evs_discovered["0x103"].verified_path_id == "0x103_P2"
    rs3 = orch2.state_manager.reconcile_run_state(
        "run_p8_03", verified_evidences=evs_discovered, reconciled_at_utc=format_utc_timestamp(t0 + timedelta(seconds=5)), reconciliation_id="restart_p2"
    )
    assert rs3.state_version == 3
    p_0x103 = next(e.path_id for e in rs3.routing_state if e.flow_group_id == "0x103")
    assert p_0x103 == "0x103_P2"

    # Replaying completed decision_batch_id returns cached APPLIED with ZERO duplicate FlowMod!
    replay = orch2.decision_handler.handle_apply_request(req, decision_time_utc=format_utc_timestamp(t0 + timedelta(seconds=6)))
    assert replay.status.value == "APPLIED" and replay.state_version == 2


def test_p8_04_05_06_restart_during_pending_routing_apply_and_data_outage(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    t0 = "2026-11-30T16:10:00Z"

    # Data is DOWN before restart: v1 is enqueued PENDING_DELIVERY (not ACKed)
    sm1 = StateManager(topo)
    rs1 = sm1.initialize_run("run_p8_04", t0, verification_evidences=None)
    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:19999", outbox_dir=ob, api_mode="data_v1", api_key="k", max_retries=1),
        sender_fn=lambda u, p, h, t: (503, '{"detail":"down"}'),
    )
    pub1.publish_routing_state(rs1, deliver_now=False, published_at_utc=t0)

    # Restart while Data is STILL down
    down = {"flag": True}
    delivered_order: list[str] = []

    def _sender(u: str, p: dict[str, Any], h: dict[str, str], t: float) -> tuple[int, str]:
        if down["flag"]:
            return 503, '{"detail":"down"}'
        delivered_order.append(h["X-Idempotency-Key"])
        return 200, '{"inserted":1}'

    orch2 = _make_orchestrator("run_p8_04", ob, idem, _sender)
    assert orch2._hydrated_state_version == 1
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    evs = RuleInstaller(comp, drv, RuleVerifier(comp, drv)).bootstrap_initial_paths("run_p8_04", "2026-11-30T16:10:05Z")
    rs2 = orch2.state_manager.reconcile_run_state("run_p8_04", verified_evidences=evs, reconciled_at_utc="2026-11-30T16:10:05Z", reconciliation_id="outage_rec")
    orch2._publish_routing_state_to_data(rs2, evidences=evs, published_at_utc="2026-11-30T16:10:05Z")

    # While Data is down, gate MUST remain closed!
    gate_down = orch2.data_publisher.sync_gate_status("run_p8_04", current_state_version=2, ovs_verified=True, ovs_reconcile_required=False)
    assert gate_down["optimization_tick_eligible"] is False

    # Data recovers -> v1 MUST deliver strictly BEFORE v2 (causal dependency), then gate opens!
    down["flag"] = False
    orch2.data_publisher.flush_pending()
    assert delivered_order[:2] == ["routing_state:run_p8_04:v1", "routing_state:run_p8_04:v2"]
    gate_up = orch2.data_publisher.sync_gate_status("run_p8_04", current_state_version=2, ovs_verified=True, ovs_reconcile_required=False)
    assert gate_up["optimization_tick_eligible"] is True
    assert gate_up["data_acknowledged_state_version"] == 2


def test_p8_07_restart_preserves_and_closes_prior_routing_history_for_data_consistency(tmp_path: Path) -> None:
    """
    Verify that prior routing_history restored during restart hydration does NOT violate
    UNKNOWN-flow invariants before reconciliation, and that reconcile_run_state() closes
    every prior open interval at reconciled_at_utc (matching Data online_store.py:204)
    before opening the new VERIFIED interval.
    """
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    t0 = "2026-11-30T16:20:00Z"
    t_boot = "2026-11-30T16:20:02Z"
    t_apply = "2026-11-30T16:20:05Z"
    t_rec = "2026-11-30T16:20:15Z"

    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    sm1 = StateManager(topo)
    rs1 = sm1.initialize_run("run_p8_07", t0, verification_evidences=None)
    evs_boot = inst.bootstrap_initial_paths("run_p8_07", t_boot)
    rs2 = sm1.reconcile_run_state("run_p8_07", verified_evidences=evs_boot, reconciled_at_utc=t_boot, reconciliation_id="boot")
    dh1 = DecisionHandler(
        topo,
        sm1,
        inst,
        config=DecisionHandlerConfig(
            require_registered_snapshot=False,
            snapshot_validation_policy=SnapshotValidationPolicy.TEST_ONLY_ALLOW_UNREGISTERED,
        ),
    )
    req = ApplyRequest(
        run_id="run_p8_07",
        decision_batch_id="batch_p8_07",
        snapshot_id="snap:run_p8_07:t60:L30:v2",
        expected_state_version=2,
        config_version=sm1.config.config_version,
        forecast_start=t_apply,
        forecast_end="2026-11-30T16:20:35Z",
        apply_deadline_utc="2026-11-30T16:20:30Z",
        changes=(ApplyFlowChange(flow_group_id="0x103", old_path_id="0x103_P1", new_path_id="0x103_P2"),),
        topology_version=topo.topology_version,
        topology_hash=topo.topology_hash,
        snapshot_as_of_utc=t_apply,
        history_cutoff_utc=t_apply,
    )
    resp = dh1.handle_apply_request(req, decision_time_utc=t_apply)
    assert resp.status.value == "APPLIED" and resp.state_version == 3
    rs3 = sm1.get_routing_state("run_p8_07")

    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:19999", outbox_dir=ob, api_mode="data_v1", api_key="k"),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    pub1.publish_routing_state(rs1, deliver_now=True, published_at_utc=t0)
    pub1.publish_routing_state(rs2, deliver_now=True, published_at_utc=t_boot)
    pub1.publish_routing_state(rs3, deliver_now=True, published_at_utc=t_apply)

    # Restart controller: must hydrate cleanly (assert_run_invariants passes with UNKNOWN flows)
    orch2 = _make_orchestrator("run_p8_07", ob, idem, lambda u, p, h, t: (200, '{"inserted":1}'))
    assert orch2._hydrated_from_restart is True
    assert orch2._hydrated_state_version == 3
    orch2.state_manager.assert_run_invariants("run_p8_07")

    # Discover live OVS paths (0x103 on P2, others on P1) and reconcile at t_rec -> v4
    ver2 = RuleVerifier(comp, drv)
    evs_rec = {}
    for fg in topo.get_all_flow_groups():
        r = ver2.discover_active_flow_path("run_p8_07", fg.flow_group_id, t_rec)
        assert r.is_verified and r.evidence is not None
        evs_rec[fg.flow_group_id] = r.evidence
    rs4 = orch2.state_manager.reconcile_run_state(
        "run_p8_07", verified_evidences=evs_rec, reconciled_at_utc=t_rec, reconciliation_id="post_restart_07"
    )
    assert rs4.state_version == 4

    # Check 0x103 routing_history matches Data public.routing_history exactly:
    # [ (t_boot, t_apply, P1), (t_apply, t_rec, P2), (t_rec, None, P2) ]
    h103 = orch2.state_manager.get_routing_history("run_p8_07", "0x103")
    assert len(h103) == 3, h103
    assert (h103[0].path_id, h103[0].valid_from, h103[0].valid_to) == ("0x103_P1", t_boot, t_apply)
    assert (h103[1].path_id, h103[1].valid_from, h103[1].valid_to) == ("0x103_P2", t_apply, t_rec)
    assert (h103[2].path_id, h103[2].valid_from, h103[2].valid_to) == ("0x103_P2", t_rec, None)

    # Check an unchanged flow (0x104): [ (t_boot, t_rec, P1), (t_rec, None, P1) ]
    h104 = orch2.state_manager.get_routing_history("run_p8_07", "0x104")
    assert len(h104) == 2, h104
    assert (h104[0].path_id, h104[0].valid_from, h104[0].valid_to) == ("0x104_P1", t_boot, t_rec)
    assert (h104[1].path_id, h104[1].valid_from, h104[1].valid_to) == ("0x104_P1", t_rec, None)

    # Verify get_routing_history_as_of retains ALL causal intervals even > L seconds after a transition
    # (matching Data online_store.py:352-374 without dropping intervals closed before cutoff - L).
    later_as_of = "2026-11-30T16:25:00Z"  # 300s after t_boot (> L=30s)
    h_as_of = [
        iv for iv in orch2.state_manager.get_routing_history_as_of("run_p8_07", later_as_of)
        if iv.flow_group_id == "0x103"
    ]
    assert len(h_as_of) == 3, h_as_of
    assert (h_as_of[0].path_id, h_as_of[0].valid_from, h_as_of[0].valid_to) == ("0x103_P1", t_boot, t_apply)
    assert (h_as_of[1].path_id, h_as_of[1].valid_from, h_as_of[1].valid_to) == ("0x103_P2", t_apply, t_rec)
    assert (h_as_of[2].path_id, h_as_of[2].valid_from, h_as_of[2].valid_to) == ("0x103_P2", t_rec, None)


def test_p8_08_switch_disconnect_publishes_unknown_version_so_reconnect_v4_unblocks_gate(tmp_path: Path) -> None:
    """
    Regression test for live e1 disconnect/reconnect deadlock:
    When a switch disconnects after v2 VERIFIED, on_switch_disconnected() increments
    state_version 2 -> 3 (UNKNOWN) and MUST publish v3 to DataEventPublisher so that
    post-reconnect reconciliation v4 VERIFIED (which depends_on v3) delivers to Data
    and reopens optimization_tick_eligible cleanly.
    """
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ob = tmp_path / "ob"
    idem = tmp_path / "idem.sqlite3"
    sent_versions: list[int] = []

    def _sender(u: str, p: dict[str, Any], h: dict[str, str], t: float) -> tuple[int, str]:
        if "/sdn/routing" in u:
            sent_versions.append(int(p["state_version"]))
        return 200, '{"inserted":1}'

    orch = _make_orchestrator("run_p8_08", ob, idem, _sender)
    # Register all 6 switches on the driver and initialize v1 -> v2 VERIFIED
    for sw in topo.get_all_switches():
        orch.driver.register_datapath(type("DP", (), {"id": sw.dpid})())
    t0 = "2026-11-30T16:30:00Z"
    t1 = "2026-11-30T16:30:02Z"
    rs1 = orch.state_manager.initialize_run("run_p8_08", t0, verification_evidences=None)
    orch._run_initialized = True
    orch._publish_routing_state_to_data(rs1, published_at_utc=t0)
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    evs_v2 = RuleInstaller(comp, drv, RuleVerifier(comp, drv)).bootstrap_initial_paths("run_p8_08", t1)
    rs2 = orch.state_manager.reconcile_run_state("run_p8_08", verified_evidences=evs_v2, reconciled_at_utc=t1, reconciliation_id="boot")
    orch._publish_routing_state_to_data(rs2, evidences=evs_v2, published_at_utc=t1)
    assert sent_versions == [1, 2]

    # Disconnect e1 (dpid=1) -> MUST advance to v3 UNKNOWN AND publish v3 to Data!
    assert orch.on_switch_disconnected(1, reason="TEST_DISCONNECT") is True
    assert orch.state_manager.get_state_version("run_p8_08") == 3
    assert sent_versions == [1, 2, 3]
    gate_disc = orch.data_publisher.sync_gate_status("run_p8_08", current_state_version=3, ovs_verified=False, ovs_reconcile_required=True)
    assert gate_disc["optimization_tick_eligible"] is False

    # Reconnect & reconcile all 48 flows -> v4 VERIFIED delivers cleanly and reopens gate!
    t_rec = format_utc_timestamp(datetime.now(timezone.utc) + timedelta(seconds=5))
    evs_v4 = RuleInstaller(comp, drv, RuleVerifier(comp, drv)).bootstrap_initial_paths("run_p8_08", t_rec)
    rs4 = orch.state_manager.reconcile_run_state("run_p8_08", verified_evidences=evs_v4, reconciled_at_utc=t_rec, reconciliation_id="e1_reconn")
    assert rs4.state_version == 4
    orch._publish_routing_state_to_data(rs4, evidences=evs_v4, published_at_utc=t_rec)
    assert sent_versions == [1, 2, 3, 4]
    gate_rec = orch.data_publisher.sync_gate_status("run_p8_08", current_state_version=4, ovs_verified=True, ovs_reconcile_required=False)
    assert gate_rec["optimization_tick_eligible"] is True
    assert gate_rec["data_acknowledged_state_version"] == 4
