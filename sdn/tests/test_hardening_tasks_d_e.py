"""
Adversarial hardening regression tests for:
- TASK D: Durability and fail-closed readiness semantics (all negative scenarios + Runner PR #15 preflight)
- TASK E: Outbox O(N_pending) scalability, causal ordering, priority fairness, and restart hash durability
"""
from __future__ import annotations

import json
from pathlib import Path
import time
import urllib.error
import pytest

from integration.orchestration.preflight import evaluate_sdn_health
from sdn.adapters.data_demand_history_provider import (
    DataAPIDemandHistoryProvider,
    DataDemandHistoryConfig,
)
from sdn.adapters.data_event_publisher import (
    DataEventPublisher,
    DataPublisherConfig,
    DeliveryStatus,
    OutboxEventRecord,
)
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
    SnapshotImmutabilityConflictError,
)
from sdn.route_verification.rule_verifier import RuleVerifier
from sdn.schemas.snapshot_models import OriginRefs

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def _make_publisher(
    tmp_path: Path,
    *,
    endpoint: str | None = "http://127.0.0.1:18080",
    sender_fn=None,
) -> DataEventPublisher:
    return DataEventPublisher(
        DataPublisherConfig(
            api_mode="data_v1",
            endpoint_base_url=endpoint,
            outbox_dir=tmp_path / "outbox",
            auto_flush=False,
            max_retries=1,
            backoff_base_s=0.0,
        ),
        sender_fn=sender_fn,
    )


def _seed_acked_v2(pub: DataEventPublisher, run_id: str = "run_d") -> None:
    rec = OutboxEventRecord(
        dedup_key=f"rs:{run_id}:v2",
        event_type="RoutingStateSnapshot",
        endpoint_path="/v1/routing-states",
        run_id=run_id,
        enqueued_at_utc="2026-12-01T00:00:00Z",
        payload={"run_id": run_id, "state_version": 2},
        status=DeliveryStatus.DELIVERED,
        attempts=1,
        acked_at_utc="2026-12-01T00:00:01Z",
        ack_http_status=200,
    )
    with pub._lock:
        pub._records[rec.dedup_key] = rec
        pub._order.append(rec.dedup_key)
        pub._index_record_locked(rec)


def test_task_d_missing_endpoint_blocks_gate(tmp_path: Path) -> None:
    pub = _make_publisher(tmp_path, endpoint=None)
    gate = pub.sync_gate_status("run_d", current_state_version=2)
    assert gate["optimization_tick_eligible"] is False
    assert gate["optimization_tick_block_reason"] == "DATA_ENDPOINT_NOT_CONFIGURED"


@pytest.mark.parametrize(
    "label,sender_fn",
    [
        ("connection_refused", lambda *_a, **_kw: (_ for _ in ()).throw(ConnectionRefusedError("refused"))),
        ("http_timeout", lambda *_a, **_kw: (_ for _ in ()).throw(TimeoutError("timed out"))),
        ("auth_401", lambda *_a, **_kw: (401, '{"detail":"unauthorized"}')),
        ("auth_403", lambda *_a, **_kw: (403, '{"detail":"forbidden"}')),
        ("conflict_409", lambda *_a, **_kw: (409, '{"detail":"conflict"}')),
        ("validation_422", lambda *_a, **_kw: (422, '{"detail":"invalid"}')),
        ("server_500", lambda *_a, **_kw: (500, '{"detail":"db_down"}')),
        ("unavailable_503", lambda *_a, **_kw: (503, '{"detail":"pg_unavailable"}')),
        ("invalid_ack_200", lambda *_a, **_kw: (200, "not-valid-json-ack")),
    ],
)
def test_task_d_outage_after_bootstrap_fails_closed_and_recovers(
    tmp_path: Path, label: str, sender_fn
) -> None:
    """Even after v2 RoutingState was ACKed, any subsequent Data/PG failure closes the gate."""
    state = {"fail": True}

    def dynamic_sender(url, body, headers, timeout):
        if state["fail"]:
            return sender_fn(url, body, headers, timeout)
        return 200, json.dumps({"status": "ok", "inserted": 1})

    pub = _make_publisher(tmp_path / label, sender_fn=dynamic_sender)
    _seed_acked_v2(pub, "run_d")
    assert pub.sync_gate_status("run_d", current_state_version=2)["optimization_tick_eligible"] is True

    # Enqueue a Snapshot event and attempt delivery while Data/PG is failing
    pub._enqueue(
        dedup_key=f"snap:run_d:{label}",
        event_type="Snapshot",
        endpoint_path="/v1/snapshots",
        run_id="run_d",
        payload={"run_id": "run_d", "snapshot_id": f"s-{label}", "content_hash": "a" * 64},
        deliver_now=True,
    )
    gate_failed = pub.sync_gate_status("run_d", current_state_version=2)
    assert gate_failed["optimization_tick_eligible"] is False
    assert gate_failed["last_delivery_failed"] is True
    assert gate_failed["optimization_tick_block_reason"] is not None

    # Runner PR #15 evaluate_sdn_health MUST reject this health payload
    health_payload = {
        "sdn_readiness": {
            "ready": True,
            "connected_switch_count": 6,
            "verified_flow_count": 48,
            "reconcile_required": False,
            "idempotency_store_durable": True,
            "demand_ledger_durable": True,
        },
        "data_sync_gate": gate_failed,
        "in_flight_batch_id": None,
        "in_flight_jobs": {},
    }
    ok, reasons = evaluate_sdn_health(health_payload)
    assert ok is False
    assert "data_sync_gate_not_eligible" in reasons

    # Now Data/PG recovers -> flush_pending succeeds -> gate reopens cleanly!
    state["fail"] = False
    pub.flush_pending()
    gate_rec = pub.sync_gate_status("run_d", current_state_version=2)
    assert gate_rec["optimization_tick_eligible"] is True
    assert gate_rec["last_delivery_failed"] is False


def test_task_d_demand_history_unhealthy_closes_gate_and_exposes_distinct_flags(tmp_path: Path) -> None:
    def failing_getter(url, headers, timeout):
        raise urllib.error.URLError("connection refused")

    prov = DataAPIDemandHistoryProvider(
        DataDemandHistoryConfig(
            endpoint_base_url="http://127.0.0.1:18080",
            api_key="test-key",
            timeout_s=0.5,
        ),
        http_get_fn=failing_getter,
    )
    # Before any fetch: durable storage configured, not yet health-verified
    s0 = prov.status_summary()
    assert s0["durable"] is True
    assert s0["durable_storage_configured"] is True
    assert s0["dependency_health_verified"] is False

    # After failed fetch: dependency_reachable=False, healthy=False
    with pytest.raises(Exception):
        prov.fetch_demand_history(
            "run_d",
            history_cutoff_utc="2026-12-01T00:01:00Z",
            snapshot_as_of_utc="2026-12-01T00:01:00Z",
            lookback_L=30,
        )
    s1 = prov.status_summary()
    assert s1["durable"] is True  # architecture still configured
    assert s1["healthy"] is False
    assert s1["dependency_reachable"] is False

    pub = _make_publisher(tmp_path)
    _seed_acked_v2(pub, "run_d")
    gate = pub.sync_gate_status(
        "run_d",
        current_state_version=2,
        dependency_healthy=s1["healthy"],
        dependency_error=s1["last_error"],
    )
    assert gate["optimization_tick_eligible"] is False
    assert str(gate["optimization_tick_block_reason"]).startswith("DEMAND_HISTORY_UNHEALTHY:")


def test_task_e_outbox_o_pending_scalability_and_restart_hash_durability(tmp_path: Path) -> None:
    """Verify O(N_pending) constant selection/gate cost at 5,000 delivered records + restart hash lookup."""
    pub = _make_publisher(
        tmp_path,
        sender_fn=lambda *_a, **_kw: (200, json.dumps({"status": "ok", "inserted": 1})),
    )
    # Enqueue 1 real Snapshot to durable outbox & deliver
    snap_hash = "b" * 64
    pub._enqueue(
        dedup_key="snap:run_e:s1",
        event_type="Snapshot",
        endpoint_path="/v1/snapshots",
        run_id="run_e",
        payload={"run_id": "run_e", "snapshot_id": "s1", "content_hash": snap_hash},
        deliver_now=True,
    )
    assert pub.lookup_snapshot_content_hash("run_e", "s1") == snap_hash

    # Simulate process restart: reload from same outbox_dir -> hash MUST still be recoverable!
    pub_restarted = _make_publisher(tmp_path)
    assert pub_restarted.lookup_snapshot_content_hash("run_e", "s1") == snap_hash

    # Populate 5,000 delivered records + 1 pending record and verify constant-time O(N_pending)
    _seed_acked_v2(pub_restarted, "run_e")
    with pub_restarted._lock:
        for i in range(5000):
            dk = f"snap:run_e:hist:{i}"
            rec = OutboxEventRecord(
                dk, "Snapshot", "/v1/snapshots", "run_e", "2026-12-01T00:00:00Z", {},
                DeliveryStatus.DELIVERED, 1, None, "2026-12-01T00:00:01Z", 200, None,
            )
            pub_restarted._records[dk] = rec
            pub_restarted._order.append(dk)
            pub_restarted._index_record_locked(rec)
        pend = OutboxEventRecord(
            "snap:run_e:pending_1", "Snapshot", "/v1/snapshots", "run_e", "2026-12-01T00:00:02Z", {},
            DeliveryStatus.PENDING_DELIVERY, 0, None, None, None, None,
        )
        pub_restarted._records[pend.dedup_key] = pend
        pub_restarted._order.append(pend.dedup_key)
        pub_restarted._index_record_locked(pend)

    t0 = time.perf_counter()
    for _ in range(100):
        with pub_restarted._lock:
            picked = pub_restarted._select_next_deliverable_key_locked(set())
        gate = pub_restarted.sync_gate_status("run_e", current_state_version=2)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert picked == ("snap:run_e:pending_1", True)
    assert gate["optimization_tick_eligible"] is True
    # 100 iterations of select + gate over 5,000 delivered records must complete in < 50 ms
    assert elapsed_ms < 50.0, f"Outbox select+gate regressed to O(N_historical): {elapsed_ms:.1f}ms"
