"""TC-I06: the frozen H5 model's real output through the Data API and PostgreSQL.

Logic: TC-I03 replays a demo-model capture. Here the actual offline-L30-H5 artifact reads a
30-bin history that was itself read back from PostgreSQL, produces 48 x 5 = 240 rows, and the
rows go through the same ingest path: reject malformed, accept once, replay writes nothing,
conflict leaves the stored batch intact, READY=240, and G0 reads a matched-horizon mean.
Complexity: O(f * L) = 1,440 demand posts, O(f * H) = 240 forecast rows.
Run: python -m unittest testing.scripts.test_postgresql_h5_i06  (needs SDN_DATABASE_URL, schema 1-5)
"""
from datetime import timedelta
import unittest

from data.ingestion.online_store import transaction
from ml.common import ContractError, digest, stamp
from ml.deployment import verify_deployment
from ml.inference.online import build_context
from ml.inference.predict import Predictor
from ml.tests.test_online import make_v14_snapshot
from integration.orchestration.context import manifest_to_run, ready_forecast_context
from optimization.load_estimator import calculate_mean_demand
from optimization.ml_contract import normalize_forecast
from testing.scripts.test_postgresql_contracts import BASE_COMMIT, ROOT, PostgreSQLContracts, utc

H5 = ROOT / "ml/saved_models/offline-L30-H5/deployment.yaml"
H1 = ROOT / "ml/saved_models/offline-L30-H1/deployment.yaml"
LOOKBACK, HORIZON = 30, 5


class H5ThroughPostgreSQL(PostgreSQLContracts):
    def test_i06_actual_h5_output_through_postgresql(self):
        selected = verify_deployment(H5)
        self.assertEqual((selected["lookback_L"], selected["horizon_H"]), (LOOKBACK, HORIZON))
        predictor = Predictor(H5)
        groups = predictor.config["flow_group_ids"]
        self.assertEqual(len(groups), 48)

        sdn = self.snapshot_capture["sdn"]
        manifest = {
            "run_id": self.run_id, "mode": "calibration", "method_id": "M3", "schedule_id": self.schedule,
            "seed": 1, "topology_version": self.topology["topology_version"],
            "config_version": sdn["config_version"], "run_started_at_utc": self.at(0),
            "traffic_started_at_utc": self.at(0),
            "phases": {"warmup_seconds": 60, "measurement_seconds": 360},
            "config_hash": sdn["config_hash"],
        }
        run = manifest_to_run(manifest, self.topology, selected, git_commit=BASE_COMMIT,
                              config_version=sdn["config_version"])
        self.assertEqual((run["lookback_bins"], run["horizon_bins"]), (LOOKBACK, HORIZON))
        with transaction() as cursor:
            cursor.execute("INSERT INTO public.split_assignments VALUES (%s,'qa','test')", (self.run_id,))
            cursor.execute("""
                INSERT INTO public.schedules
                    (schedule_id,topology_id,scenario_id,seed,split_manifest_id,seed_family,file_hash,
                     first_offset_s,duration_s)
                VALUES (%s,%s,'qa',1,%s,'qa','qa-fixture',0,420)
            """, (self.schedule, self.topology_id, self.run_id))
        self.post("runs", "RUNNER", run, {"inserted": 1})
        self.start_routing()

        # 30 traffic bins x 48 groups of demand, released through the Network role.
        cutoffBin = 160
        for group in groups:
            for index in range(cutoffBin - LOOKBACK, cutoffBin):
                self.send_demand(self.demand(group, index, round(1.0 + (index % 7) * 0.25 + int(group, 16) % 5, 4)))
        as_of = self.now()
        compact = self.history(as_of, lookback=LOOKBACK)
        self.check("history rows read back from PostgreSQL", len(compact), len(groups) * LOOKBACK)
        snapshotId = f"snap:{self.run_id}:t100:L{LOOKBACK}:v1"
        payload = dict(self.snapshot_capture["data_v1"], run_id=self.run_id, snapshot_id=snapshotId,
                       snapshot_as_of_utc=stamp(as_of), history=compact)
        self.send_snapshot(payload, inserted=1)

        # Feature input for the real model comes from the PostgreSQL read-back, not a fixture.
        wrapper, _ = make_v14_snapshot(predictor.config, self.cutoff)
        inner = wrapper["sdn"]
        values = {(r["flow_group_id"], r["bin_index"] - 60): r["requested_mbps"] for r in compact}
        for row in inner["history"]:
            row["requested_mbps"] = values[(row["flow_group_id"], row["bin_index"])]
        inner.update(run_id=self.run_id, snapshot_id=snapshotId,
                     topology_version=self.topology["topology_version"],
                     topology_hash=self.topology["topology_hash"], config_version=run["config_version"],
                     config_hash=run["config_hash"])
        for row in inner["routing_state"]:
            row.update(run_id=self.run_id, config_version=run["config_version"])
        for row in inner["routing_history"]:
            row["run_id"] = self.run_id
        inner.pop("content_hash")
        inner["content_hash"] = digest(inner)
        context = build_context(run, wrapper, predictor, max_snapshot_age_s=2.0,
                                forecast_timeout_ms=30000.0, fallback_policy="skip")
        modelTime = self.cutoff + timedelta(milliseconds=350)
        rows = predictor.predict_batch(wrapper, context, clock=lambda: modelTime)
        self.assertEqual(predictor.last_audit["status"], "OK")
        self.assertEqual(predictor.counts["native"], 1)
        self.assertEqual(len(rows), 48 * HORIZON)

        issued = stamp(self.now())
        rows = [dict(row, issued_at=issued) for row in rows]
        forecast = dict(run_id=self.run_id, snapshot_id=snapshotId,
                        forecast_batch_id=f"{self.run_id}-h5-forecast", rows=rows)

        self.post("ml/forecasts", "ML", dict(forecast, rows=rows[:-1]), status=422)
        first, *rest = rows
        self.post("ml/forecasts", "ML", dict(forecast, rows=[dict(first, predicted_mbps="1.0"), *rest]), status=422)
        self.check("rejected H5 payloads leave no batch and no prediction",
                   [self.count("forecast_batches"), self.count("predictions")], [0, 0])
        self.post("ml/forecasts", "ML", forecast, {"inserted": 240})
        self.post("ml/forecasts", "ML", forecast, {"inserted": 0})
        self.post("ml/forecasts", "ML", dict(forecast, rows=[dict(first, predicted_mbps=999), *rest]), status=409)
        self.check("batches and predictions after replay and conflict",
                   [self.count("forecast_batches"), self.count("predictions")], [1, 240])
        ready = self.get("forecasts/" + forecast["forecast_batch_id"], "OPTIMIZATION").json()
        self.check("READY expected/actual/returned rows",
                   [ready["status"], ready["expected_rows"], ready["actual_rows"], len(ready["rows"])],
                   ["READY", 240, 240, 240])
        self.assertEqual({r["forecast_start"] for r in ready["rows"]}, set(range(100, 100 + HORIZON)))

        # G0 reads the stored batch with the matched H5 profile; the H1 profile must refuse it.
        bound = ready_forecast_context(ready, run, wrapper,
                                       {"run_id": self.run_id, "state_version": inner["state_version"]},
                                       tick_at_utc=stamp(modelTime))
        normalized = normalize_forecast(bound, groups, H5)
        means = calculate_mean_demand(normalized, groups)
        for group in groups:
            predicted = [r["predicted_mbps"] for r in rows if r["flow_group_id"] == group]
            self.assertAlmostEqual(means[group], sum(predicted) / HORIZON, places=9)
        with self.assertRaises(ContractError):
            normalize_forecast(bound, groups, H1)
        print(f"TC-I06: actual H5 model, 1440 history rows -> {len(rows)} rows READY via PostgreSQL; "
              "replay inserted 0; conflict 409; G0 mean over H=5", flush=True)


def load_tests(loader, tests, pattern):
    # The parent contract suite already runs elsewhere; load only the new case.
    return unittest.TestSuite([H5ThroughPostgreSQL("test_i06_actual_h5_output_through_postgresql")])


if __name__ == "__main__":
    unittest.main()
