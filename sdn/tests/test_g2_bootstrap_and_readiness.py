"""
G2 Hotfix Regression Tests:
- Initial RoutingState bootstrap lifecycle (0 -> 1 on delayed verification, 1 on immediate verified)
- Automatic durable outbox publication of initial verified RoutingState + M8 events
- Data unavailable during bootstrap + outbox recovery + sync gate closure until ACK
- Repeated reconciliation idempotency (no unintended version bump)
- Existing run restart monotonic versioning (never resets to 1)
- Canonical /health readiness payload vs legacy, missing, malformed, and contradictory fields
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from sdn.adapters.data_event_publisher import DataEventPublisher, DataPublisherConfig, DeliveryStatus
from sdn.apps.ryu_s0_app import S0AppConfig, S0ControllerOrchestrator
from sdn.controller.state_manager import StateManager, format_utc_timestamp
from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatcher
from sdn.flow_management.route_compiler import RouteCompiler
from sdn.flow_management.rule_installer import RuleInstaller
from sdn.flow_management.switch_driver import InMemorySwitchDriver
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.scripts.preflight_and_launch_v14 import evaluate_sdn_readiness_payload

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _make_evidences(topo: TopologyRegistry, run_id: str, ts: str):
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    return inst.bootstrap_initial_paths(run_id, ts)


def test_g2_01_immediate_and_delayed_bootstrap_versions_and_restart_monotonicity() -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    t0 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    ts0 = format_utc_timestamp(t0)
    ts1 = format_utc_timestamp(t0 + timedelta(seconds=2))
    ts2 = format_utc_timestamp(t0 + timedelta(seconds=4))
    ts3 = format_utc_timestamp(t0 + timedelta(seconds=6))
    ts4 = format_utc_timestamp(t0 + timedelta(seconds=8))

    # 1. Immediate verified bootstrap -> state_version == 1
    sm_imm = StateManager(topo)
    ev_imm = _make_evidences(topo, "run_imm", ts0)
    snap_imm = sm_imm.initialize_run("run_imm", ts0, verification_evidences=ev_imm)
    assert snap_imm.state_version == 1
    assert snap_imm.reconcile_required is False

    # 2. Delayed verification after VERIFICATION_PENDING -> v1 (UNVERIFIED/UNKNOWN) -> v2 (VERIFIED)
    sm_del = StateManager(topo)
    snap_pending = sm_del.initialize_run("run_del", ts0, verification_evidences=None)
    assert snap_pending.state_version == 1
    assert snap_pending.reconcile_required is True

    ev_del_1 = _make_evidences(topo, "run_del", ts1)
    snap_v2 = sm_del.reconcile_run_state("run_del", ev_del_1, ts1, reconciliation_id="reconcile_s0")
    assert snap_v2.state_version == 2
    assert snap_v2.reconcile_required is False

    # 3. Repeated reconciliation when already VERIFIED -> NO unintended version increment
    ev_del_2 = _make_evidences(topo, "run_del", ts2)
    snap_repeat = sm_del.reconcile_run_state("run_del", ev_del_2, ts2, reconciliation_id="reconcile_repeat")
    assert snap_repeat.state_version == 2
    assert snap_repeat.reconcile_required is False

    # 4. Restart of existing run -> monotonic (2 -> 3 -> 4), NEVER resets to 1
    sv_restart = sm_del.mark_controller_restart("run_del", ts3)
    assert sv_restart == 3
    ev_del_3 = _make_evidences(topo, "run_del", ts4)
    snap_post_restart = sm_del.reconcile_run_state("run_del", ev_del_3, ts4, reconciliation_id="reconcile_restart")
    assert snap_post_restart.state_version == 4
    assert snap_post_restart.reconcile_required is False


def test_g2_02_data_acceptance_outage_recovery_conflict_and_sync_gate(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    t0 = datetime(2026, 11, 30, 10, 10, 0, tzinfo=timezone.utc)
    ts0 = format_utc_timestamp(t0)
    ts1 = format_utc_timestamp(t0 + timedelta(seconds=2))

    # Strict Data mock enforcing online_store.py rule: initial state_version must be 0 or 1
    stored_versions: dict[int, dict[str, Any]] = {}
    outage = {"down": True}

    def _strict_data_sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del headers, timeout_s
        if outage["down"]:
            return 503, '{"detail":"data unavailable"}'
        if url.endswith("/v1/sdn/routing"):
            sv = int(payload["state_version"])
            if not stored_versions and sv not in (0, 1):
                return 409, '{"detail":"Initial routing version must be 0 or 1"}'
            if sv in stored_versions:
                if stored_versions[sv] != payload:
                    return 409, '{"detail":"Routing version conflict"}'
                return 200, '{"inserted":0}'
            stored_versions[sv] = payload
            return 200, '{"inserted":48}'
        return 200, '{"inserted":1}'

    sm = StateManager(topo)
    snap_v1_pending = sm.initialize_run("run_g2_outage", ts0, verification_evidences=None)
    assert snap_v1_pending.state_version == 1
    ev1 = _make_evidences(topo, "run_g2_outage", ts1)
    snap_v2_verified = sm.reconcile_run_state("run_g2_outage", ev1, ts1)
    assert snap_v2_verified.state_version == 2

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "outbox",
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
        ),
        sender_fn=_strict_data_sender,
    )
    # Publish v1 (UNKNOWN) then v2 (VERIFIED, depends_on v1) while Data is DOWN -> queued durably, gate CLOSED!
    r1 = pub.publish_routing_state(snap_v1_pending, deliver_now=True, published_at_utc=ts0)
    r2 = pub.publish_routing_state(
        snap_v2_verified,
        deliver_now=True,
        published_at_utc=ts1,
        depends_on_dedup_key="routing_state:run_g2_outage:v1",
    )
    assert r1.status == DeliveryStatus.PENDING_DELIVERY
    assert r2.status == DeliveryStatus.PENDING_DELIVERY
    gate_down = pub.sync_gate_status("run_g2_outage", current_state_version=2, ovs_verified=True)
    assert gate_down["optimization_tick_eligible"] is False
    assert gate_down["routing_sync_pending"] is True

    # Data recovers -> flush delivers v1 (UNKNOWN) FIRST, then v2 (VERIFIED) SECOND -> gate OPENS!
    outage["down"] = False
    flushed = pub.flush_pending()
    assert flushed == {"delivered": 2, "pending": 0}
    assert 1 in stored_versions and 2 in stored_versions
    assert all(r["verification_status"] == "UNKNOWN" and r["path_id"] is None for r in stored_versions[1]["rows"])
    assert all(r["verification_status"] == "VERIFIED" and r["path_id"] is not None for r in stored_versions[2]["rows"])
    gate_up = pub.sync_gate_status("run_g2_outage", current_state_version=2, ovs_verified=True)
    assert gate_up["optimization_tick_eligible"] is True
    assert gate_up["data_acknowledged_state_version"] == 2

    # Idempotent replay of v2 succeeds with 0 conflict
    r_replay = pub.publish_routing_state(snap_v2_verified, deliver_now=True, published_at_utc=ts1)
    assert r_replay.status == DeliveryStatus.DELIVERED

    # Conflicting v1 when Data returns 409 -> sync gate fails closed with routing_conflict_detected=True
    def _conflict_sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        return 409, '{"detail":"Routing version conflict"}'

    pub_cf = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "outbox_cf",
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
        ),
        sender_fn=_conflict_sender,
    )
    pub_cf.publish_routing_state(snap_v1_pending, deliver_now=True, published_at_utc=ts0)
    gate_cf = pub_cf.sync_gate_status("run_g2_outage", current_state_version=1, ovs_verified=True)
    assert gate_cf["routing_conflict_detected"] is True
    assert gate_cf["optimization_tick_eligible"] is False


def test_g2_03_readiness_payload_canonical_legacy_missing_malformed_and_contradictory() -> None:
    # 1. Canonical /health payload (actual SDNNorthboundHTTPApp schema) -> PASS
    canonical_ok = {
        "reconcile_required": False,
        "sdn_readiness": {
            "all_48_verified": True,
            "all_switches_connected": True,
            "connected_switch_count": 6,
            "expected_switch_count": 6,
            "ready": True,
            "reconcile_required": False,
            "verified_flow_count": 48,
        },
        "data_sync_gate": {
            "api_mode": "data_v1",
            "optimization_tick_eligible": True,
            "reconcile_required": False,
            "routing_conflict_detected": False,
        },
    }
    ok, reasons = evaluate_sdn_readiness_payload(canonical_ok)
    assert ok is True and reasons == []

    # 2. Legacy alias payload -> PASS
    legacy_ok = {
        "sdn_readiness": {
            "connected_switches": 6,
            "verified_flow_groups": 48,
            "reconcile_required": False,
        },
        "data_sync_gate": {
            "api_mode": "data_v1",
            "optimization_tick_eligible": True,
        },
    }
    ok_leg, reasons_leg = evaluate_sdn_readiness_payload(legacy_ok)
    assert ok_leg is True and reasons_leg == []

    # 3. Missing fields -> FAIL CLOSED
    ok_miss, reasons_miss = evaluate_sdn_readiness_payload({"data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True}})
    assert ok_miss is False
    assert any("missing" in r for r in reasons_miss)

    # 4. Malformed (bool or string instead of int) -> FAIL CLOSED
    malformed = {
        "sdn_readiness": {
            "connected_switch_count": True,
            "verified_flow_count": "48",
            "reconcile_required": "false",
        },
        "data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True},
    }
    ok_mal, reasons_mal = evaluate_sdn_readiness_payload(malformed)
    assert ok_mal is False
    assert len(reasons_mal) >= 3

    # 5. Contradictory canonical vs legacy counts or summary booleans -> FAIL CLOSED
    contradictory = {
        "reconcile_required": True,
        "sdn_readiness": {
            "connected_switch_count": 6,
            "connected_switches": 5,
            "verified_flow_count": 48,
            "all_48_verified": False,
            "ready": False,
            "reconcile_required": False,
        },
        "data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True},
    }
    ok_con, reasons_con = evaluate_sdn_readiness_payload(contradictory)
    assert ok_con is False
    assert any("contradictory" in r for r in reasons_con)
    assert any("all_48_verified" in r for r in reasons_con)
