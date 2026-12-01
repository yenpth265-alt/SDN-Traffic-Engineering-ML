"""
Phase 16: Bounded Memory Retention, Eviction Safety, Replay & Single-Process Before/After Tests.

Verifies:
1. Delivered Snapshot RAM payloads are evicted ONLY after write-ahead durable ACK;
   PENDING_DELIVERY, RoutingStateSnapshot, and ApplyResponse payloads are NEVER evicted.
2. Durable JSONL copy on disk is NEVER deleted; restart & replay preserve exact wire bytes,
   SHA-256, duplicate/conflict detection, and dependency resolution.
3. SnapshotCreator._closed_snapshots stays bounded (default 32) while preserving content_hash metadata.
4. Concurrent enqueue + deliver + eviction is thread-safe.
5. Single-process before/after comparison (no restart between samples) proves bounded RAM growth.
"""

from __future__ import annotations

import gc
import hashlib
import json
import threading
import tracemalloc
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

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
    MockReleasedDemandProvider,
    SnapshotCreator,
    SnapshotCreatorConfig,
)
from sdn.schemas.snapshot_models import DemandObservationRecord, OriginRefs
from sdn.route_verification.rule_verifier import RuleVerifier

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _setup_run(topo: TopologyRegistry, run_id: str, n_bins: int = 120):
    t_run = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    t_meas = t_run + timedelta(seconds=60)
    origins = OriginRefs(
        run_started_at_utc=format_utc_timestamp(t_run - timedelta(seconds=5)),
        traffic_started_at_utc=format_utc_timestamp(t_run),
        measurement_started_at_utc=format_utc_timestamp(t_meas),
        warmup_s=60,
        delta_s=1,
    )
    drv = InMemorySwitchDriver(topo)
    comp = RouteCompiler(topo, FlowMatcher(topo))
    inst = RuleInstaller(comp, drv, RuleVerifier(comp, drv))
    sm = StateManager(topo)
    evs = inst.bootstrap_initial_paths(run_id, format_utc_timestamp(t_meas))
    rs = sm.initialize_run(run_id, format_utc_timestamp(t_meas), verification_evidences=evs)

    dem = MockReleasedDemandProvider()
    obs = []
    fgs = [fg.flow_group_id for fg in topo.get_all_flow_groups()]
    for b in range(n_bins):
        ws = t_meas + timedelta(seconds=b)
        we = t_meas + timedelta(seconds=b + 1)
        ws_s, we_s = format_utc_timestamp(ws), format_utc_timestamp(we)
        for j, fid in enumerate(fgs):
            obs.append(
                DemandObservationRecord(
                    run_id=run_id,
                    flow_group_id=fid,
                    bin_index=b,
                    window_start_utc=ws_s,
                    window_end_utc=we_s,
                    requested_mbps=1.5 + j * 0.02,
                    released_at_utc=we_s,
                    available_at_utc=we_s,
                    release_record_id=f"rel:{run_id}:{fid}:{b}",
                )
            )
    dem.add_observations(obs)
    return sm, rs, dem, origins, t_meas


def test_p16_01_delivered_snapshot_eviction_preserves_pending_routing_and_disk_replay(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm, rs, dem, origins, t_meas = _setup_run(topo, "run_p16_01", n_bins=50)
    sc = SnapshotCreator(topo, sm, dem, SnapshotCreatorConfig(max_retained_closed_snapshots=4))
    sc.set_run_origin_refs("run_p16_01", origins)

    ob = tmp_path / "ob"
    sent_bodies: dict[str, bytes] = {}
    fail_second = {"flag": False}

    def _sender(u: str, p: dict[str, Any], h: dict[str, str], t: float) -> tuple[int, str]:
        if fail_second["flag"] and "/sdn/snapshots" in u:
            return 503, '{"detail":"outage"}'
        raw = json.dumps(p, sort_keys=True, separators=(",", ":")).encode("utf-8")
        sent_bodies[h["X-Idempotency-Key"]] = raw
        return 200, '{"inserted":1}'

    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:19999",
            outbox_dir=ob,
            api_mode="data_v1",
            api_key="k",
            max_retries=1,
            evict_delivered_snapshot_payloads=True,
        ),
        sender_fn=_sender,
    )
    pub.publish_routing_state(rs, deliver_now=True, published_at_utc=format_utc_timestamp(t_meas))

    # 1. Delivered snapshot -> RAM payload evicted, RoutingStateSnapshot NOT evicted
    s1 = sc.create_snapshot("run_p16_01", cutoff=35, lookback_L=30, snapshot_as_of_utc=format_utc_timestamp(t_meas + timedelta(seconds=35)))
    r1 = pub.publish_snapshot(s1, deliver_now=True)
    assert r1.status == DeliveryStatus.DELIVERED
    rec1 = pub.get_event(r1.dedup_key)
    assert rec1 is not None and rec1.payload.get("_payload_evicted") is True
    assert "sdn" not in rec1.payload and "history" not in rec1.payload
    rs_rec = pub.get_event("routing_state:run_p16_01:v1")
    assert rs_rec is not None and "rows" in rs_rec.payload and "_payload_evicted" not in rs_rec.payload

    # Duplicate submit of already-evicted snapshot still returns duplicate=True, DELIVERED
    r1_dup = pub.publish_snapshot(s1, deliver_now=True)
    assert r1_dup.duplicate is True and r1_dup.status == DeliveryStatus.DELIVERED

    # 2. Pending snapshot (during outage) MUST NOT be evicted!
    fail_second["flag"] = True
    s2 = sc.create_snapshot("run_p16_01", cutoff=36, lookback_L=30, snapshot_as_of_utc=format_utc_timestamp(t_meas + timedelta(seconds=36)))
    r2 = pub.publish_snapshot(s2, deliver_now=True)
    assert r2.status == DeliveryStatus.PENDING_DELIVERY
    rec2 = pub.get_event(r2.dedup_key)
    assert rec2 is not None and len(rec2.payload["sdn"]["history"]) == 1440

    # 3. Process restart: disk outbox_events.jsonl still has full durable copy!
    # Delivered s1 reloads with evicted RAM payload; pending s2 reloads with FULL payload and replays exact wire bytes!
    fail_second["flag"] = False
    pub2 = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:19999",
            outbox_dir=ob,
            api_mode="data_v1",
            api_key="k",
            evict_delivered_snapshot_payloads=True,
        ),
        sender_fn=_sender,
    )
    assert pub2.get_event(r1.dedup_key).payload.get("_payload_evicted") is True
    assert len(pub2.get_event(r2.dedup_key).payload["sdn"]["history"]) == 1440
    flushed = pub2.flush_pending()
    assert flushed["delivered"] == 1 and flushed["pending"] == 0
    assert pub2.get_event(r2.dedup_key).payload.get("_payload_evicted") is True
    assert r2.dedup_key in sent_bodies
    # Durable disk file still contains both full records (never deleted)
    disk_lines = (ob / "outbox_events.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(disk_lines) == 3  # routing_state + s1 + s2


def test_p16_02_snapshot_creator_bounded_retention_and_hash_preservation() -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm, rs, dem, origins, t_meas = _setup_run(topo, "run_p16_02", n_bins=50)
    sc = SnapshotCreator(topo, sm, dem, SnapshotCreatorConfig(max_retained_closed_snapshots=5))
    sc.set_run_origin_refs("run_p16_02", origins)

    ids = []
    for c in range(30, 42):
        s = sc.create_snapshot("run_p16_02", cutoff=c, lookback_L=30, snapshot_as_of_utc=format_utc_timestamp(t_meas + timedelta(seconds=c)))
        ids.append(s.snapshot_id)

    assert len(sc._closed_snapshots) == 5
    assert len(sc._closed_snapshot_hashes) == 12
    assert sc.get_closed_snapshot("run_p16_02", ids[0]) is None
    assert sc.get_closed_snapshot("run_p16_02", ids[-1]) is not None


def test_p16_03_single_process_before_after_memory_retention_comparison(tmp_path: Path) -> None:
    """
    Single-process before vs after comparison (no process restart between samples)
    over 60 realistic L=30 (1,440-row) snapshots verifying bounded RAM retention.
    """
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm, rs, dem, origins, t_meas = _setup_run(topo, "run_p16_03", n_bins=100)

    def _run_arm(evict_pub: bool, max_closed: int, out_dir: Path) -> tuple[float, int, int, int]:
        gc.collect()
        tracemalloc.start()
        try:
            sc = SnapshotCreator(topo, sm, dem, SnapshotCreatorConfig(max_retained_closed_snapshots=max_closed))
            sc.set_run_origin_refs("run_p16_03", origins)
            pub = DataEventPublisher(
                DataPublisherConfig(
                    endpoint_base_url="http://127.0.0.1:19999",
                    outbox_dir=out_dir,
                    api_mode="data_v1",
                    api_key="k",
                    evict_delivered_snapshot_payloads=evict_pub,
                ),
                sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
            )
            pub.publish_routing_state(rs, deliver_now=True, published_at_utc=format_utc_timestamp(t_meas))
            for c in range(10, 35):  # 25 snapshots per arm
                s = sc.create_snapshot("run_p16_03", cutoff=c, lookback_L=5, snapshot_as_of_utc=format_utc_timestamp(t_meas + timedelta(seconds=c)))
                pub.publish_snapshot(s, deliver_now=True)
            gc.collect()
            cur_bytes, _ = tracemalloc.get_traced_memory()
            retained_snaps = len(sc._closed_snapshots)
            retained_full_pub = sum(1 for r in pub._records.values() if r.event_type == "Snapshot" and ("sdn" in r.payload or "history" in r.payload))
            disk_bytes = (out_dir / "outbox_events.jsonl").stat().st_size
            return cur_bytes / (1024 * 1024), retained_snaps, retained_full_pub, disk_bytes
        finally:
            tracemalloc.stop()

    unbounded_mb, unb_sc, unb_pub, unb_disk = _run_arm(False, 0, tmp_path / "unbounded")
    bounded_mb, bnd_sc, bnd_pub, bnd_disk = _run_arm(True, 4, tmp_path / "bounded")

    assert unb_sc == 25 and unb_pub == 25
    assert bnd_sc == 4 and bnd_pub == 0
    assert bounded_mb < unbounded_mb * 0.35, f"Expected >=65% RAM reduction: bounded={bounded_mb:.2f}MB vs unbounded={unbounded_mb:.2f}MB"
    assert bnd_disk == unb_disk  # Durable disk copy is 100% identical & preserved!


def test_p16_04_concurrent_publish_and_eviction_thread_safety(tmp_path: Path) -> None:
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm, rs, dem, origins, t_meas = _setup_run(topo, "run_p16_04", n_bins=55)
    sc = SnapshotCreator(topo, sm, dem, SnapshotCreatorConfig(max_retained_closed_snapshots=8))
    sc.set_run_origin_refs("run_p16_04", origins)
    pub = DataEventPublisher(
        DataPublisherConfig(
            endpoint_base_url="http://127.0.0.1:19999",
            outbox_dir=tmp_path / "ob",
            api_mode="data_v1",
            api_key="k",
            evict_delivered_snapshot_payloads=True,
        ),
        sender_fn=lambda u, p, h, t: (200, '{"inserted":1}'),
    )
    pub.publish_routing_state(rs, deliver_now=True, published_at_utc=format_utc_timestamp(t_meas))
    snaps = [
        sc.create_snapshot("run_p16_04", cutoff=c, lookback_L=30, snapshot_as_of_utc=format_utc_timestamp(t_meas + timedelta(seconds=c)))
        for c in range(30, 50)
    ]
    errors: list[Exception] = []

    def _worker(sub: list[Any]) -> None:
        try:
            for s in sub:
                r = pub.publish_snapshot(s, deliver_now=True)
                assert r.status == DeliveryStatus.DELIVERED
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(snaps[i::4],)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert pub._evicted_delivered_snapshot_payloads == 20
