# SDN Controller (`sdn/`)

Pure-Python OpenFlow 1.3 SDN control plane and Ryu/OS-Ken runtime adapter for the `SDN-Traffic-Engineering-ML` v1.4 integration architecture.

## 1. Architecture & Module Responsibilities

| Package | Responsibility |
| :--- | :--- |
| `sdn/controller/` | `TopologyRegistry` (canonical `v1.0` bundle + CSV hash verification), `StateManager` (authoritative `routing_state`, monotonic `state_version`, causal `routing_history`, hold-down, restart hydration & deferred reconciliation), `DecisionHandler` (fail-closed pre-write validation, `B=4` budget, `T_stale=2.0s`, `T_hold=10s`, duplicate-safe FIFO `OrderedDict` snapshot registry with in-flight pinning and conflict rejection, AC-S08 idempotency). |
| `sdn/flow_management/` | `FlowMatcher`, `RouteCompiler` (2-phase downstream-first compilation), `RuleInstaller` (two-phase install + rollback + rule counting), `SwitchDriverProtocol`, `InMemorySwitchDriver` (Windows mock), `RyuOpenFlowDriver` (live OS-Ken/OVS OF1.3 driver + isolated disabled-by-default test-only F09–F12 hook). |
| `sdn/route_verification/` | `RuleVerifier` (OpenFlow `FlowStats` read-back + non-zero packet-counter verification; `BarrierReply` alone is never sufficient for `VERIFIED`/`APPLIED`). |
| `sdn/monitoring/` | `SnapshotCreator` (strict causal `L=30` snapshots, full causal `routing_history` up to `snapshot_as_of_utc`, explicit `null` for missing bins, bounded `OrderedDict` retention for closed snapshots, content hashes, and run origins, plus post-eviction/post-restart immutability conflict protection via durable hash lookup). |
| `sdn/adapters/` | `data_api_v1_adapter` (canonical Data API v1 mapping + `X-Content-SHA256`), `DataEventPublisher` (write-ahead durable outbox JSONL, O(N_pending) scheduling & `sync_gate_status`, causal `depends_on` ordering, write-ahead ACK, bounded 8 MiB wire cache, delivered Snapshot RAM payload eviction, fail-closed dependency health gating), `SDNNorthboundHTTPApp` (`/health`, `/routing-state`, `/snapshots`, `/apply`, `/apply-status`, `/reconcile-audit` with RFC 9110 `409`/`503` immutability semantics and monotonic critical-path timings), `SQLiteBatchIdempotencyStore`. |
| `sdn/apps/` | `ryu_s0_app.py` (`S0AppConfig`, `S0ControllerOrchestrator`, OS-Ken entry point, existing-run restart hydration, switch disconnect `UNKNOWN` publication, non-destructive OVS P1/P2 reconciliation). |
| `sdn/scripts/` | `preflight_and_launch_v14.py` (fail-closed integration preflight and `--wait-ready` Runner readiness gate). |

## 2. Interface Contracts & Alignment

- **Canonical IDs (`C01`):** `flow_group_id` / `flow_cookie` = `0x103..0x806`, `path_id` = `<flow_group_id>_P1|P2`, `link_id` = `e1>c1`, topology `v1.0` (`ec6c6969019b1c36744339fb54f0f608c95402ae972859b30710dc44b5dc3956`).
- **Data API v1:** `POST /v1/sdn/routing` (before `ApplyResult`), `POST /v1/sdn/snapshots`, `POST /v1/sdn/apply-results` (48-flow expansion after `DecisionBatch` ACK), `POST /v1/runs/{run_id}/events/sdn`.
- **Optimization & Runner (PR #9, PR #13, PR #15):**
  - Preserves `NO_IMPROVEMENT` / 8-reason `KEPT` semantics (`D-06`); no-op ticks never emit `FlowMod` or increment `state_version`.
  - Reads `SDN_CONFIG_VERSION` and `SDN_CONFIG_HASH` from Runner launcher (`integration/orchestration/launcher.py`) and echoes them in `GET /health` and `Snapshot` payloads (`launch_checks.verify_sdn()` compatible).

## 3. Runtime Configuration (Strict `data_v1` Integration Profile)

Required environment variables for `SDN_STRICT_INTEGRATION_PROFILE=1`:

- `SDN_RUN_ID`, `SDN_CONFIG_VERSION`, `SDN_CONFIG_HASH`
- `SDN_DATA_API_MODE=data_v1`, `SDN_DEMAND_PROVIDER_MODE=data_v1`
- `SDN_DATA_ENDPOINT_URL`, `SDN_DATA_API_KEY`
- `SDN_DATA_OUTBOX_DIR`, `SDN_IDEMPOTENCY_DB_PATH`
- `SDN_NORTHBOUND_ENABLE=1`, `SDN_NORTHBOUND_HOST=127.0.0.1`, `SDN_NORTHBOUND_PORT`, `SDN_NORTHBOUND_TOKEN`
- `SDN_TOPOLOGY_BUNDLE_PATH`, `SDN_CSV_CONFIG_DIR`, `SDN_ENABLE_INTRA_EDGE_L3=1`
- Optional diagnostic override (not approved production default): `SDN_DATA_TIMEOUT_S=3.0` (Runner default is `1.0`).

## 4. Launch & Preflight Commands (Ubuntu Lab)

```bash
# 1. Start OS-Ken SDN Controller
osken-manager --ofp-tcp-listen-port 6633 sdn/apps/ryu_s0_app.py

# 2. Run strict preflight & wait for 6/6 switches + 48/48 VERIFIED + Data sync gate
python3 sdn/scripts/preflight_and_launch_v14.py \
  --expected-topology-version v1.0 \
  --expected-topology-hash ec6c6969019b1c36744339fb54f0f608c95402ae972859b30710dc44b5dc3956 \
  --expected-config-version 1.0 --expected-config-hash <CONFIG_HASH> \
  --check-data-health --wait-ready --timeout-s 60
```

## 5. Testing Commands

```bash
# Static & full unit/contract regression (Windows or Ubuntu)
python -m compileall -q sdn
python -m pytest -q -p no:cacheprovider sdn/tests/

# Canonical v1.0 & historical 1.0 fixtures (with Data Pydantic v2 installed)
python sdn/fixtures/data_v14_v10/verify_v10_fixtures.py --verify
python sdn/fixtures/data_v14/verify_contract_fixtures.py --verify

# Real PostgreSQL 17 integration tests (requires SDN_DATABASE_URL)
python -m unittest -v sdn.tests.integration_postgres_v14
```

## 6. Crash & Switch Disconnect Recovery Procedure

- **Controller Crash (`SIGKILL`):** Restart `osken-manager` pointing at the **same** `SDN_RUN_ID`, `SDN_DATA_OUTBOX_DIR`, and `SDN_IDEMPOTENCY_DB_PATH`. SDN hydrates from the durable outbox, keeps `optimization_tick_eligible=False`, preserves live OVS rules (`P1`/`P2`), reconciles monotonically (`vN -> vN+1`), and reopens the gate only after Data ACK.
- **Switch Disconnect/Reconnect:** `on_switch_disconnected()` publishes `v{N+1} UNKNOWN` and closes the sync gate. After switch reconnect and live counter verification across all 48 flows, SDN publishes `v{N+2} VERIFIED` and reopens the gate.

## 7. Known Limitations & Release Status

- **Status:** `release/sdn-final` is an SDN release candidate with bounded in-memory retention, fail-closed durability/readiness gating, and exact-source regression/live evidence. It explicitly does **NOT** claim `PASS_G2`, `TC-I01 PASS`, `H=1` 1-second SLA, or `PASS_SYSTEM`.
- **Distinctions:**
  - `H=1` is the forecast horizon (`1` bin), not an end-to-end 1-second system SLA.
  - Direct `launch_checks.verify_sdn()` live verification confirms Runner PR #15 `/health` and `/routing-state` wire compatibility; full native Runner launcher lifecycle (`TC-I01`) requires live Network, Data, ML, and Optimization peers.
  - `SDN_DATA_TIMEOUT_S=3.0` is a diagnostic override, not an approved production default.
  - Link overhead factor `k_e` remains `1.0 (UNCALIBRATED)` pending Network/QA S0 calibration.
  - Old remote SDN development branches remain preserved until merge and explicit cleanup approval.
- **Evidence:** Portable QA evidence package `sdn_final_qa_evidence_package.zip` (sanitized raw JSON reports, test harnesses, exact-source manifest, and `SHA256SUMS.txt`).
