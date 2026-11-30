"""Offline contract tests: no API, no simulator, no real traffic or model deserialization."""
import csv
from datetime import timedelta
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from integration.orchestration.network_delivery import check_delivery, prepare_network_delivery
from integration.orchestration.preflight import evaluate_sdn_health
from integration.orchestration.run_manifest import (
    BASELINE, BASE_DIR, PROFILES, bind_origins, compare_pair, create_plan, pinned_profile, validate_plan, utc,
)

ROOT = Path(__file__).resolve().parents[2]


def fixture_tree(directory):
    """Only metadata/configs; models intentionally not needed by a launch plan."""
    root = Path(directory)
    shutil.copytree(ROOT / "configs", root / "configs")
    target = root / BASE_DIR
    target.mkdir(parents=True)
    shutil.copy2(ROOT / BASE_DIR / "baseline_manifest.json", target)
    shutil.copytree(ROOT / BASE_DIR / "experimental", target / "experimental")
    deployment = Path("ml/saved_models/offline-L30-H5/deployment.yaml")
    (root / deployment).parent.mkdir(parents=True)
    shutil.copy2(ROOT / deployment, root / deployment)
    _, _, _, topo, _ = pinned_profile(root, "H1")
    schedule = root / "synthetic_schedule.csv"
    with schedule.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["schedule_id", "scenario_id", "seed", "split", "parent_family_id",
                         "time_offset_s", "flow_group_id", "requested_mbps"])
        for t in range(420):
            for row in topo["flow_groups"]:
                writer.writerow(["SYNTHETIC_fixture", "synthetic", 16, "test", "fixture_family",
                                 t, row["flow_group_id"], 0.1])
    return root, schedule


def plan(root, **changes):
    opts = dict(profile="H1", method_id="M3", seed=16, schedule_file="synthetic_schedule.csv",
                schedule_id="SYNTHETIC_fixture", execution_mode="dry-run", data_mode="live",
                source_checkout=BASELINE)
    opts.update(changes)
    return create_plan(root, **opts)


def health():
    return {"sdn_readiness": {"ready": True, "connected_switch_count": 6, "verified_flow_count": 48,
                             "reconcile_required": False, "idempotency_store_durable": True,
                             "demand_ledger_durable": True},
            "data_sync_gate": {"api_mode": "data_v1", "optimization_tick_eligible": True},
            "in_flight_batch_id": None, "in_flight_jobs": {}}


class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root, self.schedule = fixture_tree(self.tmp.name)

    def test_h1_h5_pair(self):
        a, b = plan(self.root), plan(self.root, profile="H5")
        self.assertEqual(a["pair_id"], b["pair_id"])
        for field in ("run_id", "config_hash", "optimizer_config_hash", "model_sha256", "ml_config_hash"):
            self.assertNotEqual(a[field], b[field], field)
        self.assertEqual((a["expected_forecast_rows"], b["expected_forecast_rows"]), (48, 240))
        self.assertEqual(a["expected_history_rows"], 1440)
        self.assertIsNone(a["traffic_started_at_utc"])
        validate_plan(self.root, a)
        validate_plan(self.root, b)
        self.assertEqual(compare_pair(self.root, a, b)["contract"], "MATCHED_PAIR")

    def test_unbound_actual_origins_keep_hash(self):
        a = plan(self.root)
        final = bind_origins(self.root, a, "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z")
        self.assertEqual(final["config_hash"], a["config_hash"])
        self.assertEqual(utc(final["measurement_started_at_utc"]) - utc(final["traffic_started_at_utc"]),
                         timedelta(seconds=60))
        validate_plan(self.root, final)
        self.assertEqual(final["status"], "ORIGINS_BOUND_NOT_EXECUTED")

    def test_invalid_origins(self):
        a = plan(self.root)
        with self.assertRaises(ValueError):
            bind_origins(self.root, a, "2026-11-30T10:01:00Z", "2026-11-30T10:00:00Z")
        with self.assertRaises(ValueError):
            bind_origins(self.root, a, "2026-11-30T10:00:00", "2026-11-30T10:00:00Z")

    def test_schedule_mutation(self):
        a = plan(self.root)
        with self.schedule.open("a") as f:
            f.write("\n")
        with self.assertRaises(ValueError):
            validate_plan(self.root, a)

    def test_runtime_mutation(self):
        a = plan(self.root)
        with (self.root / a["runtime_profile"]).open("a") as f:
            f.write("\n# mutation\n")
        with self.assertRaises(ValueError):
            validate_plan(self.root, a)

    def test_tampered_horizon(self):
        a = plan(self.root)
        a["horizon_bins"] = 5
        with self.assertRaises(ValueError):
            validate_plan(self.root, a)

    def test_mismatched_seed(self):
        with self.assertRaises(ValueError):
            plan(self.root, seed=17)

    def test_duplicate_id(self):
        plan(self.root, run_id="fixture_run")
        with self.assertRaises(FileExistsError):
            plan(self.root, run_id="fixture_run")

    def test_h5_is_experimental_m3(self):
        with self.assertRaises(ValueError):
            plan(self.root, profile="H5", method_id="M1")

    def test_invalid_oracle_mode(self):
        with self.assertRaises(ValueError):
            plan(self.root, method_id="M4")

    def test_delivery_modes(self):
        data = "http://localhost:8000"
        demand, links = data + "/v1/network/demand", data + "/v1/sdn/links"
        result = prepare_network_delivery("integration", data, demand, links, {"DATA_API_KEY": "fixture-key"})
        self.assertEqual(result["sender"], ["--release-url", demand])
        self.assertEqual(result["collector"], ["--telemetry-url", links])
        self.assertNotIn("fixture-key", json.dumps({k:v for k,v in result.items() if k != "env"}))
        self.assertIsNone(prepare_network_delivery("dry-run", data, None, None, {}))
        self.assertNotIn("DATA_API_KEY", prepare_network_delivery("offline", data, None, None,
                                                                 {"DATA_API_KEY": "fixture-key"})["env"])

    def test_delivery_invalid(self):
        data = "http://localhost:8000"
        demand, links = data + "/v1/network/demand", data + "/v1/sdn/links"
        for mode, a, b in (("integration", None, links), ("integration", demand, None),
                           ("integration", demand, "http://localhost:8001/v1/sdn/links"),
                           ("integration", links, demand), ("dry-run", demand, None),
                           ("integration", demand+"?q=1", links)):
            with self.subTest(mode=mode, a=a, b=b), self.assertRaises(ValueError):
                check_delivery(mode, data, a, b)
        with self.assertRaises(ValueError):
            prepare_network_delivery("integration", data, demand, links, {})
        with self.assertRaises(ValueError):
            prepare_network_delivery("integration", data, demand, links, {"DATA_API_KEY": "bad\nkey"})

    def test_sdn_real_health_shape(self):
        self.assertEqual(evaluate_sdn_health(health()), (True, []))
        self.assertFalse(evaluate_sdn_health({"connected_switches": 6, "verified_flow_groups": 48})[0])

    def test_sdn_gate_fail_closed(self):
        for key, value in (("connected_switch_count", 5), ("verified_flow_count", 47),
                           ("ready", False), ("reconcile_required", True),
                           ("idempotency_store_durable", False)):
            data = health()
            data["sdn_readiness"][key] = value
            self.assertFalse(evaluate_sdn_health(data)[0])
        data = health()
        data["data_sync_gate"]["optimization_tick_eligible"] = False
        self.assertFalse(evaluate_sdn_health(data)[0])
        data = health()
        data["in_flight_batch_id"] = "pending"
        self.assertFalse(evaluate_sdn_health(data)[0])


if __name__ == "__main__":
    unittest.main()
