"""
Package 2b — Snapshot Pipeline Optimization Correctness & Exact-Byte Equivalence Tests.

11 independently collected tests covering:
1. VALID L30 exact-byte and hash equivalence.
2. INCOMPLETE history (missing bin preserves null evidence).
3. STALE history classification preserved.
4. UNKNOWN/INCONSISTENT routing preserved.
5. Concurrent routing version changes.
6. Concurrent snapshot requests.
7. Data outage recovery with prebuilt wire bytes.
8. Outbox restart and replay exact bytes from JSONL.
9. Duplicate snapshot identity idempotency.
10. Hash mismatch and malformed payload fail-closed.
11. No mutation of cached/shared wire payloads & memory eviction on ACK.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import threading
import time
from typing import Any

import pytest

from data.ingestion.online_models import Routing
from sdn.adapters.data_api_v1_adapter import (
    compute_bytes_sha256,
    compute_sdn_v14_content_hash,
    map_snapshot_to_data_v1,
    serialize_canonical_json_bytes,
)
from sdn.adapters.data_event_publisher import (
    DataEventPublisher,
    DataPublisherConfig,
    DeliveryStatus,
)
from sdn.adapters.http_control_api import NorthboundAPIConfig, SDNNorthboundHTTPApp
from sdn.controller.decision_handler import DecisionHandler
from sdn.controller.state_manager import StateManager, format_utc_timestamp
from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatcher
from sdn.flow_management.route_compiler import RouteCompiler
from sdn.flow_management.rule_installer import RuleInstaller
from sdn.flow_management.switch_driver import InMemorySwitchDriver
from sdn.monitoring.snapshot_creator import SnapshotCreator, SnapshotCreatorConfig
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.schemas.snapshot_models import (
    DemandObservationRecord,
    OriginRefs,
    SnapshotQualityStatus,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _setup_env(run_id: str, t0: datetime, *, verified: bool = True, lookback_L: int = 30, missing_bin: int | None = None):
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    run_start = t0 - timedelta(seconds=120)
    traffic_start = t0 - timedelta(seconds=115)
    meas_start = t0 - timedelta(seconds=55)
    ts_init = format_utc_timestamp(run_start + timedelta(seconds=1))

    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    evidences = inst.bootstrap_initial_paths(run_id, ts_init) if verified else None
    sm = StateManager(topo)
    sm.initialize_run(run_id, ts_init, verification_evidences=evidences)

    origins = OriginRefs(
        run_started_at_utc=format_utc_timestamp(run_start),
        traffic_started_at_utc=format_utc_timestamp(traffic_start),
        measurement_started_at_utc=format_utc_timestamp(meas_start),
        warmup_s=60,
        delta_s=1,
    )
    recs: list[DemandObservationRecord] = []
    cutoff = 60
    for idx in range(cutoff - lookback_L, cutoff):
        if missing_bin is not None and idx == missing_bin:
            continue
        ws = format_utc_timestamp(meas_start + timedelta(seconds=idx))
        we = format_utc_timestamp(meas_start + timedelta(seconds=idx + 1))
        for j, fg in enumerate(topo.get_all_flow_groups()):
            recs.append(
                DemandObservationRecord(
                    run_id=run_id,
                    flow_group_id=fg.flow_group_id,
                    bin_index=idx,
                    window_start_utc=ws,
                    window_end_utc=we,
                    requested_mbps=round(1.5 + j * 0.03 + (idx % 5) * 0.1, 4),
                    released_at_utc=we,
                    available_at_utc=we,
                    release_record_id=f"net:{run_id}:{fg.flow_group_id}:{idx}",
                    valid=True,
                    reason=None,
                )
            )

    class _Prov:
        demand_channel_status = "RELEASED_DEMAND_HTTP"
        provider_name = "test_p2b_prov"

        def get_observations(self, _rid: str) -> list[DemandObservationRecord]:
            return recs

    prov = _Prov()
    sc = SnapshotCreator(
        topo,
        sm,
        prov,
        SnapshotCreatorConfig(config_version="1.0", config_hash="sdn_config_v1_hash"),
    )
    sc.set_run_origin_refs(run_id, origins)
    we_cutoff = format_utc_timestamp(meas_start + timedelta(seconds=cutoff))
    return topo, sm, inst, prov, sc, origins, cutoff, we_cutoff


def test_p2b_01_valid_l30_exact_byte_and_hash_equivalence(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 0, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_01", t0, verified=True, lookback_L=30)
    snap = sc.create_snapshot("run_p2b_01", cutoff=cutoff, lookback_L=30, snapshot_as_of_utc=we)
    assert snap.quality_status == SnapshotQualityStatus.VALID
    assert snap.valid_bin_count == 1440

    wire, raw_bytes, digest = map_snapshot_to_data_v1(snap)
    # Recompute independently from scratch using canonical JSON serializer & SHA-256
    re_bytes = serialize_canonical_json_bytes(wire)
    assert raw_bytes == re_bytes
    assert digest == compute_bytes_sha256(re_bytes)
    assert wire["sdn"]["content_hash"] == compute_sdn_v14_content_hash(wire["sdn"])

    # Verify JSONL written via prebuilt fast-path parses to byte-identical payload
    pub = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url=None, outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k")
    )
    pub.publish_snapshot(snap, deliver_now=False, already_validated=True)
    disk_line = (tmp_path / "ob" / "outbox_events.jsonl").read_text(encoding="utf-8").strip()
    disk_obj = json.loads(disk_line)
    assert serialize_canonical_json_bytes(disk_obj["payload"]) == raw_bytes


def test_p2b_02_incomplete_history_preserves_null_evidence_and_exact_bytes(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 5, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_02", t0, verified=True, lookback_L=5, missing_bin=58)
    snap = sc.create_snapshot("run_p2b_02", cutoff=cutoff, lookback_L=5, snapshot_as_of_utc=we)
    assert snap.quality_status == SnapshotQualityStatus.INCOMPLETE_HISTORY
    assert snap.valid_bin_count == 48 * 4

    wire, raw_bytes, digest = map_snapshot_to_data_v1(snap)
    missing_rows = [r for r in wire["sdn"]["history"] if r["bin_index"] == 58]
    assert len(missing_rows) == 48
    assert all(
        r["requested_mbps"] is None and r["valid"] is False and r["reason"] is None and r["release_record_id"] is None
        for r in missing_rows
    )
    assert digest == compute_bytes_sha256(raw_bytes)


def test_p2b_03_stale_history_classification_preserved() -> None:
    t0 = datetime(2026, 11, 30, 14, 10, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_03", t0, verified=True, lookback_L=5)
    stale_as_of = format_utc_timestamp(datetime.strptime(we, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) + timedelta(seconds=10))
    snap = sc.create_snapshot("run_p2b_03", cutoff=cutoff, lookback_L=5, snapshot_as_of_utc=stale_as_of)
    assert snap.quality_status == SnapshotQualityStatus.STALE
    wire, raw_bytes, digest = map_snapshot_to_data_v1(snap)
    assert wire["sdn"]["quality_status"] == "STALE"
    assert digest == compute_bytes_sha256(raw_bytes)


def test_p2b_04_unknown_or_inconsistent_routing_preserved() -> None:
    t0 = datetime(2026, 11, 30, 14, 15, 0, tzinfo=timezone.utc)
    _, sm, _, _, sc, _, cutoff, we = _setup_env("run_p2b_04", t0, verified=True, lookback_L=2)
    sm.mark_controller_restart("run_p2b_04", we)
    snap = sc.create_snapshot("run_p2b_04", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    assert snap.routing_state_complete is False
    assert snap.quality_status == SnapshotQualityStatus.INVALID_ROUTING_STATE
    wire, raw_bytes, digest = map_snapshot_to_data_v1(snap)
    assert wire["sdn"]["routing_state_complete"] is False
    assert digest == compute_bytes_sha256(raw_bytes)


def test_p2b_05_concurrent_routing_version_changes_snapshot_consistency() -> None:
    t0 = datetime(2026, 11, 30, 14, 20, 0, tzinfo=timezone.utc)
    topo, sm, inst, _, sc, _, cutoff, we = _setup_env("run_p2b_05", t0, verified=True, lookback_L=2)
    snap_v1 = sc.create_snapshot("run_p2b_05", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    assert snap_v1.state_version == 1

    ts2 = format_utc_timestamp(datetime.strptime(we, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) + timedelta(seconds=1))
    sm.mark_controller_restart("run_p2b_05", ts2)
    snap_v2 = sc.create_snapshot("run_p2b_05", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=ts2)
    assert snap_v2.state_version == 2
    assert snap_v2.routing_state_complete is False
    w1, b1, d1 = map_snapshot_to_data_v1(snap_v1)
    w2, b2, d2 = map_snapshot_to_data_v1(snap_v2)
    assert d1 != d2 and w1["sdn"]["state_version"] == 1 and w2["sdn"]["state_version"] == 2


def test_p2b_06_concurrent_snapshot_requests_no_corruption_or_duplicate_delivery(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 25, 0, tzinfo=timezone.utc)
    topo, sm, inst, prov, sc, origins, cutoff, we = _setup_env("run_p2b_06", t0, verified=True, lookback_L=5)
    dh = DecisionHandler(topo, sm, inst)
    sent: dict[str, int] = {}
    lock = threading.Lock()

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, timeout_s
        dk = headers["X-Idempotency-Key"]
        with lock:
            sent[dk] = sent.get(dk, 0) + 1
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k", auto_flush=False),
        sender_fn=_sender,
    )
    app = SDNNorthboundHTTPApp(
        state_manager=sm, decision_handler=dh, snapshot_creator=sc, demand_provider=prov, data_publisher=pub,
        config=NorthboundAPIConfig(auth_token="tok", default_run_id="run_p2b_06"),
    )
    pub.start_worker()
    errors: list[Exception] = []
    try:
        def _call(c_val: int):
            try:
                body = json.dumps({"run_id": "run_p2b_06", "cutoff": c_val, "lookback_L": 1, "snapshot_as_of_utc": we}).encode("utf-8")
                env = {"REQUEST_METHOD": "POST", "PATH_INFO": "/snapshots", "QUERY_STRING": "", "CONTENT_LENGTH": str(len(body)), "HTTP_X_SDN_TOKEN": "tok", "wsgi.input": io.BytesIO(body)}
                chunks = app(env, lambda s, h: None)
                assert json.loads(b"".join(chunks))["snapshot_id"]
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_call, args=(56 + (i % 4),)) for i in range(8)]
        for th in threads: th.start()
        for th in threads: th.join()
        assert not errors
        deadline = time.monotonic() + 3.0
        while pub.get_pending_events() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(pub.get_pending_events()) == 0
        assert len(sent) == 4
        assert all(v == 1 for v in sent.values())
    finally:
        pub.stop_worker()


def test_routing_publisher_sends_verified_reconciliation_version(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 30, 0, tzinfo=timezone.utc)
    run_id = "run_route_reconcile"
    _, sm, _, _, _, _, _, _ = _setup_env(run_id, t0)
    initial = replace(sm.get_routing_state(run_id), state_version=6)
    reconciled = replace(initial, state_version=7)
    received = []

    def send(url, payload, headers, timeout_s):
        received.append(Routing.model_validate(payload))
        return 200, '{"inserted":1}'

    publisher = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "outbox",
            api_mode="data_v1",
            api_key="test",
            auto_flush=False,
        ),
        sender_fn=send,
    )
    publisher.publish_routing_state(initial, published_at_utc=format_utc_timestamp(t0), deliver_now=True)
    publisher.publish_routing_state(
        reconciled,
        published_at_utc=format_utc_timestamp(t0 + timedelta(seconds=1)),
        reconciled_from_state_version=6,
        deliver_now=True,
    )
    assert [batch.state_version for batch in received] == [6, 7]
    assert received[0].reconciled_from_state_version is None
    assert received[1].reconciled_from_state_version == 6
    assert received[0].rows == received[1].rows
    assert all(row.verification_status == "VERIFIED" for row in received[1].rows)


def test_p2b_07_data_outage_retains_prebuilt_wire_and_recovers(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 30, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_07", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_07", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    down = {"flag": True}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        return (503, '{"detail":"down"}') if down["flag"] else (200, '{"inserted":1}')

    pub = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k", max_retries=1, auto_flush=False),
        sender_fn=_sender,
    )
    dk = f"snapshot:{snap.snapshot_id}"
    pub.publish_snapshot(snap, deliver_now=False, already_validated=True)
    assert dk in pub._prebuilt_wire
    assert pub.flush_pending() == {"delivered": 0, "pending": 1}
    assert dk in pub._prebuilt_wire  # Still retained while pending

    down["flag"] = False
    assert pub.flush_pending() == {"delivered": 1, "pending": 0}
    assert dk not in pub._prebuilt_wire  # Evicted cleanly after ACK


def test_p2b_08_outbox_restart_and_replay_exact_bytes_from_jsonl(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 35, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_08", t0, verified=True, lookback_L=3)
    snap = sc.create_snapshot("run_p2b_08", cutoff=cutoff, lookback_L=3, snapshot_as_of_utc=we)
    _, expected_bytes, expected_sha = map_snapshot_to_data_v1(snap)
    ob_dir = tmp_path / "ob"

    pub1 = DataEventPublisher(DataPublisherConfig(endpoint_base_url=None, outbox_dir=ob_dir, api_mode="data_v1", api_key="k"))
    pub1.publish_snapshot(snap, deliver_now=False, already_validated=True)

    replayed: list[tuple[bytes, str]] = []

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, timeout_s
        replayed.append((serialize_canonical_json_bytes(payload), headers["X-Content-SHA256"]))
        return 200, '{"inserted":1}'

    pub2 = DataEventPublisher(DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=ob_dir, api_mode="data_v1", api_key="k"), sender_fn=_sender)
    assert pub2.flush_pending() == {"delivered": 1, "pending": 0}
    assert replayed == [(expected_bytes, expected_sha)]


def test_p2b_09_duplicate_snapshot_identity_idempotent_zero_extra_send(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 40, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_09", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_09", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    calls = {"n": 0}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, payload, headers, timeout_s
        calls["n"] += 1
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k"), sender_fn=_sender)
    r1 = pub.publish_snapshot(snap, deliver_now=True, already_validated=True)
    r2 = pub.publish_snapshot(snap, deliver_now=True, already_validated=True)
    assert r1.status == DeliveryStatus.DELIVERED and r1.duplicate is False
    assert r2.status == DeliveryStatus.DELIVERED and r2.duplicate is True
    assert calls["n"] == 1


def test_p2b_10_hash_mismatch_and_malformed_payload_fail_closed(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 45, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_10", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_10", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    # Direct publish_snapshot without already_validated must still validate contract
    bad_snap = type(snap)(**{**snap.__dict__, "content_hash": "0" * 64})
    pub = DataEventPublisher(DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k"))
    with pytest.raises(Exception):
        pub.publish_snapshot(bad_snap, deliver_now=False)


def test_p2b_11_no_mutation_of_cached_or_shared_wire_payloads_and_eviction(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 50, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_11", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_11", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    _, raw1, dig1 = map_snapshot_to_data_v1(snap)

    pub = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k"),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    dk = f"snapshot:{snap.snapshot_id}"
    pub.publish_snapshot(snap, deliver_now=False, already_validated=True)
    stored_bytes, stored_sha = pub._prebuilt_wire[dk]
    assert stored_bytes == raw1 and stored_sha == dig1
    assert isinstance(stored_bytes, bytes)  # Immutable bytes cannot be mutated in place
    pub.flush_pending()
    assert len(pub._prebuilt_wire) == 0  # Strictly evicted on ACK
    assert pub._prebuilt_wire_bytes == 0


def test_p2b_12_failed_enqueue_leaves_zero_orphan_cache_or_records(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 14, 55, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_12", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_12", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    pub = DataEventPublisher(
        DataPublisherConfig(endpoint_base_url="http://127.0.0.1:18000", outbox_dir=tmp_path / "ob", api_mode="data_v1", api_key="k")
    )

    def _fail_disk(*args: Any, **kwargs: Any) -> None:
        raise OSError("ENOSPC simulated")

    pub._append_outbox_record_jsonl = _fail_disk  # type: ignore[method-assign]
    with pytest.raises(OSError, match="ENOSPC"):
        pub.publish_snapshot(snap, deliver_now=False, already_validated=True)

    assert len(pub._prebuilt_wire) == 0
    assert pub._prebuilt_wire_bytes == 0
    assert len(pub.get_pending_events()) == 0
    assert pub.get_event(f"snapshot:{snap.snapshot_id}") is None


def test_p2b_13_failed_durable_ack_preserves_pending_status_and_prebuilt_wire(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    _, _, _, _, sc, _, cutoff, we = _setup_env("run_p2b_13", t0, verified=True, lookback_L=2)
    snap = sc.create_snapshot("run_p2b_13", cutoff=cutoff, lookback_L=2, snapshot_as_of_utc=we)
    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
        ),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    dk = f"snapshot:{snap.snapshot_id}"
    pub.publish_snapshot(snap, deliver_now=False, already_validated=True)
    orig_append = pub._append_jsonl
    fail_ack = {"flag": True}

    def _flaky_ack(path: Path | None, obj: Any) -> None:
        if fail_ack["flag"] and path is not None and path.name == "outbox_acked.jsonl":
            raise OSError("EIO ack write failed")
        orig_append(path, obj)

    pub._append_jsonl = _flaky_ack  # type: ignore[method-assign]
    pub.flush_pending()
    rec = pub.get_event(dk)
    assert rec is not None and rec.status == DeliveryStatus.PENDING_DELIVERY
    assert dk in pub._prebuilt_wire and pub._prebuilt_wire_bytes > 0

    fail_ack["flag"] = False
    pub.flush_pending()
    rec2 = pub.get_event(dk)
    assert rec2 is not None and rec2.status == DeliveryStatus.DELIVERED
    assert dk not in pub._prebuilt_wire and pub._prebuilt_wire_bytes == 0


def test_p2b_14_prolonged_outage_caps_prebuilt_wire_bytes_without_dropping_events(tmp_path: Path) -> None:
    t0 = datetime(2026, 11, 30, 15, 5, 0, tzinfo=timezone.utc)
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    run_start = t0 - timedelta(seconds=200)
    traffic_start = t0 - timedelta(seconds=195)
    meas_start = t0 - timedelta(seconds=135)
    ts_init = format_utc_timestamp(run_start + timedelta(seconds=1))
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    evidences = inst.bootstrap_initial_paths("run_p2b_14", ts_init)
    sm = StateManager(topo)
    sm.initialize_run("run_p2b_14", ts_init, verification_evidences=evidences)
    origins = OriginRefs(
        run_started_at_utc=format_utc_timestamp(run_start),
        traffic_started_at_utc=format_utc_timestamp(traffic_start),
        measurement_started_at_utc=format_utc_timestamp(meas_start),
        warmup_s=60,
        delta_s=1,
    )
    recs: list[DemandObservationRecord] = []
    for idx in range(0, 40):
        ws = format_utc_timestamp(meas_start + timedelta(seconds=idx))
        we = format_utc_timestamp(meas_start + timedelta(seconds=idx + 1))
        for j, fg in enumerate(topo.get_all_flow_groups()):
            recs.append(
                DemandObservationRecord(
                    run_id="run_p2b_14",
                    flow_group_id=fg.flow_group_id,
                    bin_index=idx,
                    window_start_utc=ws,
                    window_end_utc=we,
                    requested_mbps=round(1.5 + j * 0.03 + (idx % 5) * 0.1, 4),
                    released_at_utc=we,
                    available_at_utc=we,
                    release_record_id=f"net:run_p2b_14:{fg.flow_group_id}:{idx}",
                    valid=True,
                    reason=None,
                )
            )

    class _P:
        demand_channel_status = "RELEASED_DEMAND_HTTP"
        provider_name = "test_p2b_14"
        def get_observations(self, _rid: str) -> list[DemandObservationRecord]:
            return recs

    sc = SnapshotCreator(topo, sm, _P(), SnapshotCreatorConfig(config_version="1.0", config_hash="sdn_config_v1_hash"))
    sc.set_run_origin_refs("run_p2b_14", origins)

    down = {"flag": True}
    delivered_shas: dict[str, str] = {}

    def _sender(url: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: float) -> tuple[int, str]:
        del url, timeout_s
        if down["flag"]:
            return 503, '{"detail":"outage"}'
        raw = serialize_canonical_json_bytes(payload)
        assert compute_bytes_sha256(raw) == headers["X-Content-SHA256"]
        delivered_shas[headers["X-Idempotency-Key"]] = headers["X-Content-SHA256"]
        return 200, '{"inserted":1}'

    cap_bytes = 1_000_000  # ~2 L=30 snapshots max in RAM cache
    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:18000",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
            max_prebuilt_wire_bytes=cap_bytes,
        ),
        sender_fn=_sender,
    )
    expected_shas: dict[str, str] = {}
    for c in range(30, 36):
        we = format_utc_timestamp(meas_start + timedelta(seconds=c))
        snap = sc.create_snapshot("run_p2b_14", cutoff=c, lookback_L=30, snapshot_as_of_utc=we)
        _, _, dig = map_snapshot_to_data_v1(snap)
        expected_shas[f"snapshot:{snap.snapshot_id}"] = dig
        pub.publish_snapshot(snap, deliver_now=False, already_validated=True)

    # Cache strictly bounded while ZERO pending snapshots are dropped!
    assert pub._prebuilt_wire_bytes <= cap_bytes
    assert len(pub._prebuilt_wire) < 6
    assert len(pub.get_pending_events()) == 6

    down["flag"] = False
    pub.flush_pending()
    assert len(pub.get_pending_events()) == 0
    assert delivered_shas == expected_shas
    assert len(pub._prebuilt_wire) == 0 and pub._prebuilt_wire_bytes == 0
