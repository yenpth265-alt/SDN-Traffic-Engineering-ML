"""Native Launcher contract tests; no real network, Data API, privileged command or DB."""
import copy
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from integration.orchestration.launch_checks import (
    ack_count, local_endpoints, register_run, s0_rules_ready, verify_ready_rows, verify_sdn,
)
from integration.orchestration.launcher import approved, required_env, wait_for, main
from integration.orchestration.mininet_worker import probe_initial_paths
from integration.orchestration.network_delivery import prepare_network_delivery
from integration.orchestration.preflight import ROLE_KEYS
from integration.orchestration.readback import compare_rows, records

ROOT = Path(__file__).resolve().parents[2]
TOPO = json.loads((ROOT / "configs/network/topology_bundle.json").read_text())
RUN = {"run_id": "test-launcher", "topology_id": TOPO["topology_hash"], "config_version": "v1.0",
       "config_hash": "b" * 64, "horizon_bins": 1, "lookback_bins": 30,
       "run_started_at_utc": "2026-12-01T00:00:00Z",
       "traffic_started_at_utc": "2026-12-01T00:01:00Z",
       "measurement_started_at_utc": "2026-12-01T00:02:00Z", "manifest": {"run_id": "test-launcher"}}


class LauncherTests(unittest.TestCase):
    def test_management_origin_is_local_and_separate(self):
        profile = {"data_base_url": "http://172.31.240.1:8000", "sdn_base_url": "http://127.0.0.1:18080"}
        self.assertEqual(local_endpoints(profile), ("172.31.240.1", 8000, "172.31.240.0/28", 18080))
        for url in ("http://127.0.0.1:8000", "http://10.0.0.1:8000", "http://172.31.240.5:8000"):
            with self.assertRaises(ValueError):
                local_endpoints(dict(profile, data_base_url=url))

    def test_delivery_config_before_any_launch(self):
        base = "http://172.31.240.1:8000"
        with self.assertRaises(ValueError):
            prepare_network_delivery("integration", base, None, base + "/v1/sdn/links", {})
        self.assertIsNone(prepare_network_delivery("dry-run", base, None, None, {}))
        result = prepare_network_delivery("integration", base, base + "/v1/network/demand",
                                          base + "/v1/sdn/links", {"DATA_API_KEY": "fixture-only"})
        self.assertEqual(result["sender"], ["--release-url", base + "/v1/network/demand"])
        self.assertEqual(result["collector"], ["--telemetry-url", base + "/v1/sdn/links"])

    def test_approval_cannot_be_reused_for_other_run_or_horizon(self):
        plan = {"git_commit": "a" * 40, "run_id": "r", "config_hash": "b" * 64, "profile": "H1"}
        approval = {**plan, "gate": "G2_PILOT_AUTHORIZED", "approval_ref": "fixture"}
        approved(plan, approval)
        for key, invalid in (("profile", "H5"), ("run_id", "other"), ("git_commit", "x"), ("config_hash", "y")):
            with self.assertRaises(ValueError):
                approved(plan, dict(approval, **{key: invalid}))

    def test_environment_roles(self):
        env = {key: "fixture" for key in (*ROLE_KEYS, "SDN_SDN_KEY", "SDN_DATABASE_URL",
                                         "SDN_QA_READBACK_DATABASE_URL")}
        required_env(env)
        with self.assertRaises(ValueError):
            required_env(dict(env, SDN_NETWORK_KEY="different"))
        env.pop("SDN_ML_KEY")
        with self.assertRaises(ValueError):
            required_env(env)

    def test_registration_exact_replay_and_catalog(self):
        requests = []
        def api(method, path, body=None):
            if method == "POST":
                requests.append(copy.deepcopy(body))
                return {"inserted": 1 if len(requests) == 1 else 0}
            if path.endswith("/topology"):
                return TOPO
            return {**RUN, "status": "running"}
        result = register_run(api, RUN, TOPO)
        self.assertEqual(result["identical_replay_inserted"], 0)
        self.assertEqual(requests, [RUN, RUN])

    def test_registration_rejects_bootstrap_collision_or_context_mismatch(self):
        with self.assertRaises(ValueError):
            register_run(lambda *a: {"inserted": 0}, RUN, TOPO)
        def api(method, path, body=None):
            return {"inserted": 1} if method == "POST" else {**RUN, "status": "ok"}
        with self.assertRaises(ValueError):
            register_run(api, RUN, TOPO)

    def test_strict_ack_counts(self):
        for value in (True, None, "0", 2, -1):
            with self.assertRaises(ValueError):
                ack_count({"inserted": value}, "inserted", {0, 1})
        self.assertEqual(ack_count({"inserted": 0}, "inserted", {0}), 0)

    def test_s0_probe_gate_uses_installed_rules_before_verified_flows(self):
        plan = {**RUN, **{key: TOPO[key] for key in ("topology_hash", "topology_version")}}
        health = {**plan, "readiness_state": "VERIFICATION_PENDING",
                  "sdn_readiness": {"connected_switch_count": 6, "verified_flow_count": 0}}
        self.assertTrue(s0_rules_ready(health, plan))
        self.assertFalse(s0_rules_ready(dict(health, readiness_state="BOOTSTRAPPING"), plan))
        self.assertFalse(s0_rules_ready(dict(health, sdn_readiness={"connected_switch_count": 5}), plan))
        with self.assertRaisesRegex(ValueError, "initial rules"):
            s0_rules_ready(dict(health, readiness_state="INSTALL_FAILED"), plan)
        with self.assertRaisesRegex(ValueError, "run_id"):
            s0_rules_ready(dict(health, run_id="different-run"), plan)

    def test_s0_probes_cover_canonical_flow_groups_in_host_namespaces(self):
        hosts = {}
        for item in TOPO["hosts"]:
            host = Mock()
            host.name = item["host_id"]
            host.popen.return_value.wait.return_value = 0
            hosts[host.name] = host
        net = Mock(hosts=list(hosts.values()))
        flow_groups = {flow["flow_group_id"] for flow in TOPO["flow_groups"]}
        results = probe_initial_paths(net, TOPO, time.time() + 5)
        self.assertEqual(results, dict.fromkeys(flow_groups, True))
        for name, source in hosts.items():
            self.assertEqual(source.popen.call_count, 6)
            for call in source.popen.call_args_list:
                self.assertEqual(call.args[0][-3:-1], ["-I", f"{name}-eth0"])
        expired = probe_initial_paths(net, TOPO, time.time() - 1)
        self.assertEqual(expired, dict.fromkeys(flow_groups, False))
        self.assertTrue(all(host.popen.call_count == 6 for host in hosts.values()))

    def test_sdn_matches_native_schema_and_rejects_closed_sync(self):
        health = {"run_id": RUN["run_id"], "config_version": "v1.0", "topology_hash": TOPO["topology_hash"],
                  "topology_version": "v1.0",
                  "sdn_readiness": {"ready": True, "connected_switch_count": 6, "verified_flow_count": 48,
                                    "reconcile_required": False, "idempotency_store_durable": True,
                                    "demand_ledger_durable": True},
                  "data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True}}
        routing = {"run_id": RUN["run_id"], "config_version": "v1.0", "topology_version": "v1.0",
                   "state_version": 1, "routing_state_complete": True, "reconcile_required": False,
                   "data_sync_gate": {"optimization_tick_eligible": True},
                   "routing_state": [{"flow_group_id": r["flow_group_id"], "path_id": r["initial_path_id"],
                                      "verification_status": "VERIFIED"} for r in TOPO["initial_paths"]]}
        self.assertEqual(verify_sdn(health, routing, RUN, TOPO)["verified_flows"], 48)
        with self.assertRaises(ValueError):
            verify_sdn(health, dict(routing, data_sync_gate={"optimization_tick_eligible": False}), RUN, TOPO)
        with self.assertRaises(ValueError):
            verify_sdn(health, dict(routing, routing_state=routing["routing_state"][:-1]), RUN, TOPO)

    def test_h1_h5_ready_coverage_and_duplicates(self):
        for horizon in (1, 5):
            run = dict(RUN, horizon_bins=horizon)
            rows = [{"run_id": run["run_id"], "flow_group_id": g["flow_group_id"], "forecast_start": t,
                     "forecast_end": t + 1} for g in TOPO["flow_groups"] for t in range(30, 30 + horizon)]
            ready = {"status": "READY", "run_id": run["run_id"], "rows": rows}
            verify_ready_rows(ready, run, TOPO, 30)
            self.assertEqual(len(rows), 48 * horizon)
            with self.assertRaises(ValueError):
                verify_ready_rows(dict(ready, rows=rows[:-1] + rows[:1]), run, TOPO, 30)

    def test_db_readback_compares_content_not_just_count(self):
        expected = [{"flow_group_id": "f", "bin_index": 1, "requested_mbps": 1.0}]
        class Cursor:
            def execute(self, sql, params):
                self.params = params
            def fetchall(self):
                return [dict(expected[0], topology_id=RUN["topology_id"])]
        cur = Cursor()
        self.assertEqual(compare_rows(cur, "demand_observations", RUN, expected,
                                      ("flow_group_id", "bin_index")), 1)
        self.assertEqual(cur.params, (RUN["run_id"],))
        with self.assertRaises(ValueError):
            compare_rows(cur, "demand_observations", RUN, [dict(expected[0], bin_index=2)],
                         ("flow_group_id", "bin_index"))

    def test_truncated_raw_fails_instead_of_fabricating_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "raw.jsonl"
            path.write_text('{"some": "data"}', encoding="utf-8")
            with self.assertRaises(ValueError):
                list(records(path))

    def test_wait_barrier_checks_process_liveness(self):
        with self.assertRaises(RuntimeError):
            wait_for(lambda: True, 0, lambda: (_ for _ in ()).throw(RuntimeError("child exited")))

    def test_dry_run_never_enters_native_execution(self):
        plan = {"run_id": "r", "profile": "H1", "execution_mode": "dry-run",
                "delivery": {"release_url": None, "telemetry_url": None}}
        with patch("sys.argv", ["launcher", "dummy.json"]), \
             patch("integration.orchestration.launcher.read_json", return_value=plan), \
             patch("integration.orchestration.launcher.validate_plan", return_value={"data_base_url": "http://127.0.0.1:8000"}), \
             patch("integration.orchestration.launcher.execute") as execute:
            main()
            execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
