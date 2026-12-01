"""
Adversarial hardening regression tests for:
- TASK A: DecisionHandler bounded duplicate-safe snapshot registry
- TASK B: SnapshotCreator comprehensive bounded retention
- TASK C: Snapshot immutability after cache eviction & replay
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
import threading
import pytest

from sdn.controller.decision_handler import (
    DecisionHandler,
    DecisionHandlerConfig,
)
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
from sdn.schemas.snapshot_models import OriginRefs, Snapshot

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _build_env(
    *,
    max_registered_snapshots: int = 4,
    max_retained_closed_snapshots: int = 4,
):
    reg = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm = StateManager(reg)
    drv = InMemorySwitchDriver(reg)
    comp = RouteCompiler(reg, FlowMatcher(reg))
    ver = RuleVerifier(comp, drv)
    inst = RuleInstaller(comp, drv, ver)
    prov = MockReleasedDemandProvider()
    sc = SnapshotCreator(
        reg,
        sm,
        prov,
        config=SnapshotCreatorConfig(
            max_retained_closed_snapshots=max_retained_closed_snapshots,
        ),
    )
    dh = DecisionHandler(
        reg,
        sm,
        inst,
        config=DecisionHandlerConfig(
            max_registered_snapshots=max_registered_snapshots,
        ),
    )
    return reg, sm, prov, sc, dh


def _init_run(reg, sm, prov, sc, run_id: str, max_bins: int = 20) -> OriginRefs:
    sm.initialize_run(run_id, "2026-11-12T08:59:00Z")
    origins = OriginRefs(
        run_started_at_utc="2026-11-12T08:59:00Z",
        traffic_started_at_utc="2026-11-12T08:59:00Z",
        measurement_started_at_utc="2026-11-12T09:00:00Z",
        warmup_s=60,
        delta_s=1,
    )
    sc.set_run_origin_refs(run_id, origins)
    prov.populate_uniform_window(
        run_id=run_id,
        flow_group_ids=[fg.flow_group_id for fg in reg.get_all_flow_groups()],
        origin_refs=origins,
        start_bin=0,
        end_bin_exclusive=max_bins,
        base_mbps=5.0,
    )
    return origins


def test_task_a_duplicate_registration_10000_times_is_bounded() -> None:
    """Reproduces duplicate-order unbounded growth when same snapshot is registered 10,000 times."""
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=4)
    _init_run(reg, sm, prov, sc, "run_dup_10k", max_bins=5)
    snap = sc.create_snapshot("run_dup_10k", cutoff=2, lookback_L=2)

    for _ in range(10_000):
        dh.register_snapshot(snap)

    assert len(dh._registered_snapshots) == 1
    assert not hasattr(dh, "_registered_snapshot_order"), (
        "Duplicate order list must not exist; use a single authoritative OrderedDict."
    )
    assert dh.get_registered_snapshot("run_dup_10k", snap.snapshot_id) is snap


def test_task_a_distinct_exceeding_capacity_and_deterministic_fifo() -> None:
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=4)
    _init_run(reg, sm, prov, sc, "run_fifo", max_bins=12)
    snaps = [sc.create_snapshot("run_fifo", cutoff=k, lookback_L=2) for k in range(2, 10)]

    for s in snaps[:4]:
        dh.register_snapshot(s)
    # Re-registering oldest snap[0] must be idempotent and NOT move it to back of FIFO
    dh.register_snapshot(snaps[0])
    dh.register_snapshot(snaps[4])

    assert len(dh._registered_snapshots) == 4
    assert dh.get_registered_snapshot("run_fifo", snaps[0].snapshot_id) is None
    for s in snaps[1:5]:
        assert dh.get_registered_snapshot("run_fifo", s.snapshot_id) is s


def test_task_a_mixed_duplicate_and_unique_and_multi_run_isolation() -> None:
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=4)
    _init_run(reg, sm, prov, sc, "run_a", max_bins=8)
    _init_run(reg, sm, prov, sc, "run_b", max_bins=8)
    sa1 = sc.create_snapshot("run_a", cutoff=2, lookback_L=2, snapshot_id="shared-id-1")
    sb1 = sc.create_snapshot("run_b", cutoff=2, lookback_L=2, snapshot_id="shared-id-1")
    sa2 = sc.create_snapshot("run_a", cutoff=3, lookback_L=2)
    sb2 = sc.create_snapshot("run_b", cutoff=3, lookback_L=2)

    for _ in range(20):
        dh.register_snapshot(sa1)
        dh.register_snapshot(sb1)
    dh.register_snapshot(sa2)
    dh.register_snapshot(sb2)

    assert len(dh._registered_snapshots) == 4
    assert dh.get_registered_snapshot("run_a", "shared-id-1") is sa1
    assert dh.get_registered_snapshot("run_b", "shared-id-1") is sb1
    assert sa1.content_hash != sb1.content_hash


def test_task_a_conflicting_payload_same_identity_raises() -> None:
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=4)
    _init_run(reg, sm, prov, sc, "run_conflict", max_bins=6)
    snap = sc.create_snapshot("run_conflict", cutoff=2, lookback_L=2)
    dh.register_snapshot(snap)
    # Identical content hash -> idempotent
    dh.register_snapshot(replace(snap))
    # Different content hash -> must raise ValueError (conflict)
    mutated = replace(snap, content_hash="0" * 64)
    with pytest.raises(ValueError, match="conflict"):
        dh.register_snapshot(mutated)


def test_task_a_in_flight_pinned_snapshot_not_evicted() -> None:
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=2)
    _init_run(reg, sm, prov, sc, "run_pin", max_bins=10)
    snaps = [sc.create_snapshot("run_pin", cutoff=k, lookback_L=2) for k in range(2, 7)]

    dh.register_snapshot(snaps[0])
    with dh.pin_snapshot("run_pin", snaps[0].snapshot_id):
        for s in snaps[1:]:
            dh.register_snapshot(s)
        # snaps[0] MUST still be present while pinned
        assert dh.get_registered_snapshot("run_pin", snaps[0].snapshot_id) is snaps[0]
    # After unpin, bounded eviction enforces max_registered_snapshots=2
    assert len(dh._registered_snapshots) <= 2


def test_task_a_concurrent_register_and_lookup() -> None:
    reg, sm, prov, sc, dh = _build_env(max_registered_snapshots=8)
    _init_run(reg, sm, prov, sc, "run_conc", max_bins=30)
    snaps = [sc.create_snapshot("run_conc", cutoff=k, lookback_L=2) for k in range(2, 22)]
    errors: list[Exception] = []

    def worker(idx: int) -> None:
        try:
            for _ in range(50):
                s = snaps[idx % len(snaps)]
                dh.register_snapshot(s)
                _ = dh.get_registered_snapshot("run_conc", s.snapshot_id)
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(worker, range(32)))

    assert not errors
    assert len(dh._registered_snapshots) <= 8


def test_task_a_retention_config_validation() -> None:
    # Zero is valid (no idle cache retention)
    cfg0 = DecisionHandlerConfig(max_registered_snapshots=0)
    assert cfg0.max_registered_snapshots == 0
    # Negative, bool, and non-int are rejected
    with pytest.raises(ValueError):
        DecisionHandlerConfig(max_registered_snapshots=-1)
    with pytest.raises(ValueError):
        DecisionHandlerConfig(max_registered_snapshots=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        DecisionHandlerConfig(max_registered_snapshots="4")  # type: ignore[arg-type]


# =============================================================================
# TASK B & TASK C — SnapshotCreator Bounded Retention & Post-Eviction Immutability
# =============================================================================


def test_task_b_snapshot_creator_hashes_and_origins_are_bounded() -> None:
    """Reproduces unbounded _closed_snapshot_hashes and _origins_by_run growth."""
    reg = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm = StateManager(reg)
    prov = MockReleasedDemandProvider()
    sc = SnapshotCreator(
        reg,
        sm,
        prov,
        config=SnapshotCreatorConfig(
            max_retained_closed_snapshots=4,
            max_retained_snapshot_hashes=16,
            max_retained_run_origins=8,
        ),
    )
    assert not hasattr(sc, "_closed_snapshot_order"), (
        "Duplicate _closed_snapshot_order list must not exist; use OrderedDict."
    )
    # Create 40 unique snapshots across 12 sequential runs
    for r_idx in range(12):
        rid = f"run_seq_{r_idx}"
        _init_run(reg, sm, prov, sc, rid, max_bins=6)
        for cutoff in range(2, 6):
            sc.create_snapshot(rid, cutoff=cutoff, lookback_L=2)

    assert len(sc._closed_snapshots) <= 4
    assert len(sc._closed_snapshot_hashes) <= 16
    assert len(sc._origins_by_run) <= 8


def test_task_b_snapshot_creator_config_validation() -> None:
    with pytest.raises(ValueError):
        SnapshotCreatorConfig(max_retained_closed_snapshots=-1)
    with pytest.raises(ValueError):
        SnapshotCreatorConfig(max_retained_snapshot_hashes=-1)
    with pytest.raises(ValueError):
        SnapshotCreatorConfig(max_retained_run_origins=0)


def test_task_c_immutability_after_eviction_and_late_arrival_rejects_mutation() -> None:
    """
    Task C core reproduction:
    1. Create snapshot A (with incomplete/initial demand).
    2. Evict snapshot A from _closed_snapshots RAM cache.
    3. Late demand observations arrive changing the bin values.
    4. Retry create_snapshot() with same (run_id, snapshot_id).
    Must NOT silently return a mutated snapshot with a different content_hash!
    """
    reg, sm, prov, sc, _dh = _build_env(max_retained_closed_snapshots=2)
    origins = _init_run(reg, sm, prov, sc, "run_immut", max_bins=10)
    # Remove bin 0 observations for flow 0x103 initially so snapshot A has DATA_MISSING for it
    prov._records_by_run["run_immut"] = [
        r for r in prov._records_by_run["run_immut"]
        if not (r.flow_group_id == "0x103" and r.bin_index == 0)
    ]

    snap_a = sc.create_snapshot("run_immut", cutoff=2, lookback_L=2, snapshot_id="snap-A")
    # Evict snap-A by creating 3 newer snapshots
    sc.create_snapshot("run_immut", cutoff=3, lookback_L=2, snapshot_id="snap-B")
    sc.create_snapshot("run_immut", cutoff=4, lookback_L=2, snapshot_id="snap-C")
    sc.create_snapshot("run_immut", cutoff=5, lookback_L=2, snapshot_id="snap-D")
    assert sc.get_closed_snapshot("run_immut", "snap-A") is None

    # Late arrival populates missing bin 0 for 0x103
    prov.populate_uniform_window(
        run_id="run_immut",
        flow_group_ids=["0x103"],
        origin_refs=origins,
        start_bin=0,
        end_bin_exclusive=1,
        base_mbps=99.0,
    )

    # Retrying snap-A must NOT silently mutate it!
    from sdn.monitoring.snapshot_creator import SnapshotImmutabilityConflictError

    with pytest.raises(SnapshotImmutabilityConflictError):
        sc.create_snapshot("run_immut", cutoff=2, lookback_L=2, snapshot_id="snap-A")


def test_task_c_replay_after_eviction_identical_content_is_idempotent() -> None:
    """When observations did not change, replaying an evicted snapshot produces identical hash and succeeds."""
    reg, sm, prov, sc, _dh = _build_env(max_retained_closed_snapshots=2)
    _init_run(reg, sm, prov, sc, "run_replay_ok", max_bins=10)
    snap_a = sc.create_snapshot("run_replay_ok", cutoff=2, lookback_L=2, snapshot_id="snap-A")
    sc.create_snapshot("run_replay_ok", cutoff=3, lookback_L=2, snapshot_id="snap-B")
    sc.create_snapshot("run_replay_ok", cutoff=4, lookback_L=2, snapshot_id="snap-C")
    assert sc.get_closed_snapshot("run_replay_ok", "snap-A") is None

    snap_a_replay = sc.create_snapshot("run_replay_ok", cutoff=2, lookback_L=2, snapshot_id="snap-A")
    assert snap_a_replay.content_hash == snap_a.content_hash


def test_task_c_durable_hash_lookup_survives_restart_and_prevents_silent_mutation() -> None:
    """After controller restart (empty RAM), durable hash lookup still blocks conflicting replay."""
    reg = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    sm = StateManager(reg)
    prov = MockReleasedDemandProvider()
    durable_hashes: dict[tuple[str, str], str] = {}

    sc1 = SnapshotCreator(reg, sm, prov)
    origins = _init_run(reg, sm, prov, sc1, "run_restart_immut", max_bins=8)
    snap_a = sc1.create_snapshot("run_restart_immut", cutoff=2, lookback_L=2, snapshot_id="snap-R1")
    durable_hashes[("run_restart_immut", "snap-R1")] = snap_a.content_hash

    # Simulate controller restart: brand-new SnapshotCreator with empty RAM, wired to durable_hash_lookup
    sc2 = SnapshotCreator(
        reg,
        sm,
        prov,
        durable_hash_lookup=lambda rid, sid: durable_hashes.get((rid, sid)),
    )
    sc2.set_run_origin_refs("run_restart_immut", origins)

    # Identical replay after restart -> succeeds with matching hash
    replayed = sc2.create_snapshot("run_restart_immut", cutoff=2, lookback_L=2, snapshot_id="snap-R1")
    assert replayed.content_hash == snap_a.content_hash

    # Now mutate demand and restart again -> MUST raise SnapshotImmutabilityConflictError
    prov._records_by_run["run_restart_immut"] = [
        r for r in prov._records_by_run["run_restart_immut"]
        if not (r.flow_group_id == "0x103" and r.bin_index == 0)
    ]
    sc3 = SnapshotCreator(
        reg,
        sm,
        prov,
        durable_hash_lookup=lambda rid, sid: durable_hashes.get((rid, sid)),
    )
    sc3.set_run_origin_refs("run_restart_immut", origins)
    from sdn.monitoring.snapshot_creator import SnapshotImmutabilityConflictError

    with pytest.raises(SnapshotImmutabilityConflictError):
        sc3.create_snapshot("run_restart_immut", cutoff=2, lookback_L=2, snapshot_id="snap-R1")


def test_task_c_concurrent_creation_same_snapshot_returns_identical_hash() -> None:
    reg, sm, prov, sc, _dh = _build_env(max_retained_closed_snapshots=8)
    _init_run(reg, sm, prov, sc, "run_conc_snap", max_bins=8)
    results: list[Snapshot] = []
    errors: list[Exception] = []

    def worker(_i: int) -> None:
        try:
            results.append(sc.create_snapshot("run_conc_snap", cutoff=2, lookback_L=2, snapshot_id="snap-conc"))
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(worker, range(16)))

    assert not errors
    assert len(results) == 16
    assert len({s.content_hash for s in results}) == 1

