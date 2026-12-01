"""
Package 2 — DataEventPublisher Outbox Priority Scheduling, Wake-on-Enqueue & Telemetry Tests.

14 independently collected tests verifying:
1. Snapshot queued behind 48 M8 events.
2. Wake-on-enqueue without waiting for the full flush interval.
3. Critical event priority when dependencies are satisfied.
4. Blocked critical event cannot bypass its dependency.
5. v2 cannot be delivered before v1 ACK.
6. ApplyResult cannot precede its required RoutingState ACK.
7. Data outage and retry recovery.
8. Outbox process restart and replay.
9. Exact-byte replay and idempotency.
10. Concurrent enqueue and flush without duplicate delivery.
11. Continuous snapshot traffic does not starve M8.
12. Malformed/conflicting payload remains fail-closed.
13. In-flight slow audit request behavior.
14. Backlog drain and shutdown behavior.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import threading
import time
from typing import Any

from sdn.adapters.data_api_v1_adapter import (
    compute_bytes_sha256,
    serialize_canonical_json_bytes,
)
from sdn.adapters.data_event_publisher import (
    DataEventPublisher,
    DataPublisherConfig,
    DeliveryStatus,
)
from sdn.controller.state_manager import StateManager, format_utc_timestamp
from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatcher
from sdn.flow_management.route_compiler import RouteCompiler
from sdn.flow_management.rule_installer import RuleInstaller
from sdn.flow_management.switch_driver import InMemorySwitchDriver
from sdn.monitoring.snapshot_creator import (
    SnapshotCreator,
    SnapshotCreatorConfig,
)
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.schemas.apply_models import ApplyFlowResult, ApplyResponse
from sdn.schemas.snapshot_models import DemandObservationRecord, OriginRefs
from sdn.schemas.state_models import (
    BatchStatus,
    FlowDecisionStatus,
    VerificationEvidence,
    VerificationStatus,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _build_topo_and_verified_state(run_id: str, t0: datetime):
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    ts0 = format_utc_timestamp(t0)
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    evidences = inst.bootstrap_initial_paths(run_id, ts0)
    sm = StateManager(topo)
    snap_rs = sm.initialize_run(run_id, ts0, verification_evidences=evidences)
    return topo, sm, snap_rs, evidences


def _make_snapshot(topo: TopologyRegistry, sm: StateManager, run_id: str, t0: datetime, cutoff: int = 1):
    run_start = t0 - timedelta(seconds=120)
    traffic_start = t0 - timedelta(seconds=115)
    meas_start = t0 - timedelta(seconds=55)
    origins = OriginRefs(
        run_started_at_utc=format_utc_timestamp(run_start),
        traffic_started_at_utc=format_utc_timestamp(traffic_start),
        measurement_started_at_utc=format_utc_timestamp(meas_start),
        warmup_s=60,
        delta_s=1,
    )
    recs: list[DemandObservationRecord] = []
    eff_cutoff = 60 + cutoff
    ws = format_utc_timestamp(meas_start + timedelta(seconds=eff_cutoff - 1))
    we = format_utc_timestamp(meas_start + timedelta(seconds=eff_cutoff))
    for fg in topo.get_all_flow_groups():
        recs.append(
            DemandObservationRecord(
                run_id=run_id,
                flow_group_id=fg.flow_group_id,
                bin_index=eff_cutoff - 1,
                window_start_utc=ws,
                window_end_utc=we,
                requested_mbps=2.5,
                released_at_utc=we,
                available_at_utc=we,
                release_record_id=f"net:{run_id}:{fg.flow_group_id}:{eff_cutoff - 1}",
                valid=True,
                reason=None,
            )
        )

    class _MemDemandProvider:
        demand_channel_status = "RELEASED_DEMAND_HTTP"
        provider_name = "test_mem_provider"

        def get_observations(self, _run_id: str) -> list[DemandObservationRecord]:
            return recs

    prov = _MemDemandProvider()
    sc = SnapshotCreator(
        topo,
        sm,
        prov,
        SnapshotCreatorConfig(config_version="1.0", config_hash="sdn_config_v1_hash"),
    )
    sc.set_run_origin_refs(run_id, origins)
    return sc.create_snapshot(run_id, cutoff=eff_cutoff, lookback_L=1, snapshot_as_of_utc=we)


def _enqueue_48_m8_events(pub: DataEventPublisher, run_id: str, evidences: dict[str, VerificationEvidence]) -> None:
    for fid in sorted(evidences.keys(), key=lambda x: int(x, 16)):
        pub.publish_verification_evidence(run_id, evidences[fid], deliver_now=False)


def test_p2_01_snapshot_queued_behind_48_m8_events(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_01", t0)
    snap = _make_snapshot(topo, sm, "run_p2_01", t0, cutoff=2)

    delivered_order: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        delivered_order.append(headers["X-SDN-Event-Type"])
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    _enqueue_48_m8_events(pub, "run_p2_01", evidences)
    pub.publish_snapshot(snap, deliver_now=False)

    res = pub.flush_pending()
    assert res == {"delivered": 49, "pending": 0}
    assert delivered_order[0] == "Snapshot"
    assert delivered_order.count("VerificationEvidence") == 48
    tr = pub.get_delivery_trace(f"snapshot:{snap.snapshot_id}")
    assert tr is not None
    assert tr["priority_class"] == "CRITICAL"
    assert tr["audit_queue_depth_at_enqueue"] == 48
    assert tr["queue_wait_ms"] is not None and tr["http_ms"] is not None


def test_p2_02_wake_on_enqueue_avoids_full_flush_interval_sleep(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 5, 0, tzinfo=timezone.utc)
    topo, sm, _, _ = _build_topo_and_verified_state("run_p2_02", t0)
    snap = _make_snapshot(topo, sm, "run_p2_02", t0, cutoff=2)

    delivered_evt = threading.Event()

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        delivered_evt.set()
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
            flush_interval_s=2.0,  # Large poll interval; wake-on-enqueue must beat it by >10x
            wake_on_enqueue=True,
        ),
        sender_fn=_sender,
    )
    pub.start_worker()
    try:
        time.sleep(0.05)  # Let worker enter idle wait
        t_enq = time.monotonic()
        pub.publish_snapshot(snap, deliver_now=False)
        assert delivered_evt.wait(timeout=0.5), "Worker did not wake on enqueue within 500ms"
        elapsed_ms = (time.monotonic() - t_enq) * 1000.0
        assert elapsed_ms < 400.0
    finally:
        pub.stop_worker()


def test_p2_03_critical_event_priority_when_dependencies_satisfied(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 10, 0, tzinfo=timezone.utc)
    topo, sm, rs_v1, evidences = _build_topo_and_verified_state("run_p2_03", t0)
    snap = _make_snapshot(topo, sm, "run_p2_03", t0, cutoff=2)

    order: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        order.append(headers["X-SDN-Event-Type"])
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    _enqueue_48_m8_events(pub, "run_p2_03", evidences)
    pub.publish_routing_state(rs_v1, deliver_now=False)
    pub.publish_snapshot(snap, deliver_now=False)

    pub.flush_pending()
    assert order[:2] == ["RoutingStateSnapshot", "Snapshot"]
    assert all(ev == "VerificationEvidence" for ev in order[2:])


def test_p2_04_blocked_critical_event_cannot_bypass_dependency(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 15, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_04", t0)
    sm_del = StateManager(topo)
    rs_v1 = sm_del.initialize_run("run_p2_04", format_utc_timestamp(t0), verification_evidences=None)
    rs_v2 = sm_del.reconcile_run_state("run_p2_04", evidences, format_utc_timestamp(t0 + timedelta(seconds=1)))

    seen: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        seen.append(headers["X-Idempotency-Key"])
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    # Enqueue v2 BEFORE v1 exists -> v2 must remain blocked and NEVER be sent
    pub.publish_routing_state(rs_v2, deliver_now=False, depends_on_dedup_key="routing_state:run_p2_04:v1")
    pub.publish_verification_evidence("run_p2_04", next(iter(evidences.values())), deliver_now=False)
    res1 = pub.flush_pending()
    assert res1 == {"delivered": 1, "pending": 1}
    assert "routing_state:run_p2_04:v2" not in seen
    tr_v2 = pub.get_delivery_trace("routing_state:run_p2_04:v2")
    assert tr_v2 is not None and tr_v2["dependency_first_blocked_mono"] is not None

    # Now enqueue v1 -> v1 delivers first, then v2 unblocks and delivers second
    pub.publish_routing_state(rs_v1, deliver_now=False)
    res2 = pub.flush_pending()
    assert res2 == {"delivered": 2, "pending": 0}
    assert seen[-2:] == ["routing_state:run_p2_04:v1", "routing_state:run_p2_04:v2"]


def test_p2_05_routing_v2_cannot_be_delivered_before_v1_ack(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 20, 0, tzinfo=timezone.utc)
    topo, _, _, evidences = _build_topo_and_verified_state("run_p2_05", t0)
    sm = StateManager(topo)
    rs_v1 = sm.initialize_run("run_p2_05", format_utc_timestamp(t0), verification_evidences=None)
    rs_v2 = sm.reconcile_run_state("run_p2_05", evidences, format_utc_timestamp(t0 + timedelta(seconds=1)))

    delivered_versions: list[int] = []
    v1_allow = {"ok": False}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, headers, timeout_s
        sv = int(payload["state_version"])
        if sv == 1 and not v1_allow["ok"]:
            return 503, '{"detail":"temp outage"}'
        delivered_versions.append(sv)
        return 200, '{"inserted":48}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    pub.publish_routing_state(rs_v1, deliver_now=False)
    pub.publish_routing_state(rs_v2, deliver_now=False, depends_on_dedup_key="routing_state:run_p2_05:v1")

    res_fail = pub.flush_pending()
    assert res_fail == {"delivered": 0, "pending": 2}
    assert delivered_versions == []

    v1_allow["ok"] = True
    res_ok = pub.flush_pending()
    assert res_ok == {"delivered": 2, "pending": 0}
    assert delivered_versions == [1, 2]


def test_p2_06_apply_result_cannot_precede_required_routing_state_ack(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 25, 0, tzinfo=timezone.utc)
    topo, sm, rs_v1, evidences = _build_topo_and_verified_state("run_p2_06", t0)
    ts = format_utc_timestamp(t0)
    ap_resp = ApplyResponse(
        run_id="run_p2_06",
        decision_batch_id="batch_p2_06",
        status=BatchStatus.APPLIED,
        state_version=1,
        completed_at=ts,
        rule_count=1,
        results=(
            ApplyFlowResult(
                flow_group_id="0x103",
                actual_path_id="0x103_P1",
                status=FlowDecisionStatus.APPLIED,
                verification_status=VerificationStatus.VERIFIED,
                reason=None,
                rule_count=1,
                applied_at=ts,
                old_path_id="0x103_P1",
                proposed_path_id="0x103_P1",
            ),
        ),
    )

    sent_types: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        sent_types.append(headers["X-SDN-Event-Type"])
        return 200, '{"inserted":48}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    _enqueue_48_m8_events(pub, "run_p2_06", evidences)
    # Enqueue ApplyResponse BEFORE RoutingState v1
    pub.publish_apply_response(
        ap_resp,
        deliver_now=False,
        full_routing_state=rs_v1,
        expand_unchanged_as_kept=True,
        require_routing_state_ack=True,
    )
    pub.publish_routing_state(rs_v1, deliver_now=False)

    pub.flush_pending()
    assert sent_types.index("RoutingStateSnapshot") < sent_types.index("ApplyResponse")
    assert sent_types[:2] == ["RoutingStateSnapshot", "ApplyResponse"]


def test_p2_07_data_outage_and_retry_recovery_with_telemetry(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 30, 0, tzinfo=timezone.utc)
    topo, sm, rs_v1, _ = _build_topo_and_verified_state("run_p2_07", t0)
    snap = _make_snapshot(topo, sm, "run_p2_07", t0, cutoff=2)

    state = {"down": True}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        if state["down"]:
            return 503, '{"detail":"down"}'
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=2,
            backoff_base_s=0.025,
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    pub.publish_routing_state(rs_v1, deliver_now=False)
    pub.publish_snapshot(snap, deliver_now=False)
    r_down = pub.flush_pending()
    assert r_down == {"delivered": 0, "pending": 2}
    tr_fail = pub.get_delivery_trace(f"snapshot:{snap.snapshot_id}")
    assert tr_fail is not None and tr_fail["attempts"] == 2 and tr_fail["retry_backoff_ms"] > 0.0

    state["down"] = False
    r_up = pub.flush_pending()
    assert r_up == {"delivered": 2, "pending": 0}
    tr_ok = pub.get_delivery_trace(f"snapshot:{snap.snapshot_id}")
    assert tr_ok is not None and tr_ok["final_status"] == DeliveryStatus.DELIVERED.value
    assert tr_ok["ack_persist_ms"] is not None


def test_p2_08_outbox_process_restart_and_replay_preserves_durability(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 35, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_08", t0)
    snap = _make_snapshot(topo, sm, "run_p2_08", t0, cutoff=2)
    ob_dir = tmp_path / "ob_restart"

    # Process 1 enqueues while Data is unreachable (no endpoint)
    pub1 = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url=None, outbox_dir=ob_dir, api_mode="data_v1", api_key="k", auto_flush=False)
    )
    _enqueue_48_m8_events(pub1, "run_p2_08", evidences)
    pub1.publish_snapshot(snap, deliver_now=False)
    assert len(pub1.get_pending_events()) == 49

    # Process 2 loads durable outbox and flushes with priority
    order: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        order.append(headers["X-SDN-Event-Type"])
        return 200, '{"inserted":1}'

    pub2 = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=ob_dir,
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    res = pub2.flush_pending()
    assert res == {"delivered": 49, "pending": 0}
    assert order[0] == "Snapshot"
    assert order.count("VerificationEvidence") == 48


def test_p2_09_exact_byte_replay_and_idempotency(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 40, 0, tzinfo=timezone.utc)
    topo, sm, _, _ = _build_topo_and_verified_state("run_p2_09", t0)
    snap = _make_snapshot(topo, sm, "run_p2_09", t0, cutoff=2)

    captured: list[tuple[bytes, str]] = []
    calls = {"n": 0}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, timeout_s
        raw = serialize_canonical_json_bytes(payload)
        captured.append((raw, headers["X-Content-SHA256"]))
        calls["n"] += 1
        if calls["n"] == 1:
            return 503, '{"detail":"retry"}'
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=2,
            backoff_base_s=0.001,
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    pub.publish_snapshot(snap, deliver_now=False)
    pub.flush_pending()
    assert len(captured) == 2
    assert captured[0][0] == captured[1][0]
    assert captured[0][1] == captured[1][1] == compute_bytes_sha256(captured[0][0])

    # Duplicate enqueue after delivery returns duplicate=True with 0 extra HTTP sends
    dup = pub.publish_snapshot(snap, deliver_now=True)
    assert dup.duplicate is True and dup.status == DeliveryStatus.DELIVERED
    assert len(captured) == 2


def test_p2_10_concurrent_enqueue_and_flush_without_duplicate_delivery(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 45, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_10", t0)

    counts: dict[str, int] = {}
    lock = threading.Lock()

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        time.sleep(0.002)
        dk = headers["X-Idempotency-Key"]
        with lock:
            counts[dk] = counts.get(dk, 0) + 1
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
            flush_interval_s=0.05,
        ),
        sender_fn=_sender,
    )
    pub.start_worker()
    try:
        def _enq_m8():
            _enqueue_48_m8_events(pub, "run_p2_10", evidences)

        def _enq_snaps():
            for c in range(2, 8):
                pub.publish_snapshot(_make_snapshot(topo, sm, "run_p2_10", t0, cutoff=c), deliver_now=False)

        t1 = threading.Thread(target=_enq_m8)
        t2 = threading.Thread(target=_enq_snaps)
        t3 = threading.Thread(target=pub.flush_pending)
        t1.start(); t2.start(); t3.start()
        t1.join(); t2.join(); t3.join()

        deadline = time.monotonic() + 5.0
        while pub.get_pending_events() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert len(pub.get_pending_events()) == 0
        assert len(counts) == 54
        assert all(v == 1 for v in counts.values()), f"Duplicate deliveries detected: {counts}"
    finally:
        pub.stop_worker()


def test_p2_11_continuous_snapshot_traffic_does_not_starve_m8(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 50, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_11", t0)

    order: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        order.append(headers["X-SDN-Event-Type"])
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
            max_consecutive_critical=4,
        ),
        sender_fn=_sender,
    )
    # Enqueue 10 critical snapshots + 5 M8 audit events
    for c in range(2, 12):
        pub.publish_snapshot(_make_snapshot(topo, sm, "run_p2_11", t0, cutoff=c), deliver_now=False)
    for fid in sorted(evidences.keys(), key=lambda x: int(x, 16))[:5]:
        pub.publish_verification_evidence("run_p2_11", evidences[fid], deliver_now=False)

    res = pub.flush_pending()
    assert res == {"delivered": 15, "pending": 0}
    # Anti-starvation fairness: after at most 4 consecutive Snapshots, 1 VerificationEvidence MUST run!
    assert order[:5] == ["Snapshot", "Snapshot", "Snapshot", "Snapshot", "VerificationEvidence"]
    assert order[5:10] == ["Snapshot", "Snapshot", "Snapshot", "Snapshot", "VerificationEvidence"]


def test_p2_12_malformed_or_conflicting_payload_remains_fail_closed(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 12, 55, 0, tzinfo=timezone.utc)
    topo, sm, rs_v1, _ = _build_topo_and_verified_state("run_p2_12", t0)

    attempts_seen = {"n": 0}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        attempts_seen["n"] += 1
        return 409, '{"detail":"Routing version conflict"}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=3,
            auto_flush=False,
        ),
        sender_fn=_sender,
    )
    pub.publish_routing_state(rs_v1, deliver_now=False)
    res = pub.flush_pending()
    assert res == {"delivered": 0, "pending": 1}
    assert attempts_seen["n"] == 1  # Deterministic 409 is never blindly retried
    gate = pub.sync_gate_status("run_p2_12", current_state_version=1, ovs_verified=True)
    assert gate["routing_conflict_detected"] is True
    assert gate["optimization_tick_eligible"] is False


def test_p2_13_in_flight_slow_audit_request_behavior(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 13, 0, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_13", t0)
    snap = _make_snapshot(topo, sm, "run_p2_13", t0, cutoff=2)

    audit_started = threading.Event()
    release_audit = threading.Event()
    delivered_order: list[str] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        et = headers["X-SDN-Event-Type"]
        if et == "VerificationEvidence" and not audit_started.is_set():
            audit_started.set()
            release_audit.wait(timeout=2.0)
        delivered_order.append(et)
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
            flush_interval_s=0.5,
        ),
        sender_fn=_sender,
    )
    _enqueue_48_m8_events(pub, "run_p2_13", evidences)
    pub.start_worker()
    try:
        assert audit_started.wait(timeout=1.0)
        # Enqueue Snapshot WHILE 1st audit HTTP request is in flight -> must preempt remaining 47 audits!
        pub.publish_snapshot(snap, deliver_now=False)
        release_audit.set()

        deadline = time.monotonic() + 3.0
        while len(delivered_order) < 49 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(delivered_order) == 49
        # At most 1 in-flight audit completes before Snapshot runs!
        assert delivered_order[0] == "VerificationEvidence"
        assert delivered_order[1] == "Snapshot"
    finally:
        pub.stop_worker()


def test_p2_14_backlog_drain_and_graceful_shutdown(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 13, 5, 0, tzinfo=timezone.utc)
    topo, sm, _, evidences = _build_topo_and_verified_state("run_p2_14", t0)

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            auto_flush=False,
            flush_interval_s=1.0,
        ),
        sender_fn=_sender,
    )
    _enqueue_48_m8_events(pub, "run_p2_14", evidences)
    pub.start_worker()
    deadline = time.monotonic() + 3.0
    while pub.get_pending_events() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(pub.get_pending_events()) == 0
    assert len(pub.get_delivered_events()) == 48

    t_stop = time.monotonic()
    pub.stop_worker(timeout_s=2.0)
    assert (time.monotonic() - t_stop) < 0.5
    assert pub.worker_running is False
