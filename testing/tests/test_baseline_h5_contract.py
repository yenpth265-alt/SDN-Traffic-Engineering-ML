"""TC-M05: frozen H1/H5 model-to-contract smoke, not PostgreSQL or live OVS."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess

import pytest
import yaml

from data.ingestion.online_models import ForecastBatch, Snapshot
from integration.orchestration.context import manifest_to_run, ready_forecast_context
from ml.common import ContractError, ROW_FIELDS, digest, stamp
from ml.deployment import verify_deployment
from ml.inference.online import build_context, build_forecast_batch
from ml.inference.predict import Predictor
from ml.tests.test_online import make_v14_snapshot
from optimization.config_loader import load_optimization_config
from optimization.load_estimator import calculate_mean_demand
from optimization.ml_contract import normalize_forecast


ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "testing/baselines/2026_11_30"
PROFILES = {
    1: ROOT / "configs/experiments/runtime.yaml",
    5: BASE / "experimental/runtime_h5.yaml",
}


def test_paired_h1_h5_artifact_and_contract(monkeypatch):
    monkeypatch.chdir(ROOT)
    topology = json.loads((ROOT / "configs/network/topology_bundle.json").read_text(encoding="utf-8"))
    network = yaml.safe_load((ROOT / "configs/network/config.yaml").read_text(encoding="utf-8"))
    git_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    cutoff = datetime(2026, 11, 26, 9, 2, 40, tzinfo=timezone.utc)
    traffic_origin = cutoff - timedelta(seconds=160)
    tick_time = cutoff + timedelta(milliseconds=350)
    histories = {}
    runs = {}
    batches = {}

    for horizon, profile_path in PROFILES.items():
        profile = yaml.safe_load(profile_path.read_text(encoding="utf-8"))
        deployment = ROOT / profile["ml_deployment_config"]
        selected = verify_deployment(deployment)
        optimizer = load_optimization_config(ROOT / profile["optimization_config"])
        assert (selected["lookback_L"], selected["horizon_H"], selected["delta_s"]) == (30, horizon, 1)
        assert optimizer["H"] == horizon
        assert (ROOT / optimizer["ml_deployment_config"]).resolve() == deployment.resolve()
        assert optimizer["model_sha256"] == selected["model_sha256"]
        assert optimizer["ml_config_sha256"] == selected["ml_config_sha256"]

        manifest = {
            "run_id": f"qa-horizon-contract-h{horizon}",
            "mode": "calibration",
            "method_id": "M3",
            "schedule_id": "qa-synthetic-paired-horizon",
            "seed": 1,
            "topology_version": topology["topology_version"],
            "config_version": network["config_version"],
            "run_started_at_utc": stamp(traffic_origin),
            "traffic_started_at_utc": stamp(traffic_origin),
            "phases": {"warmup_seconds": 60, "measurement_seconds": 360},
            "config_hash": hashlib.sha256(f"synthetic-paired-horizon-{horizon}".encode()).hexdigest(),
        }
        run = manifest_to_run(manifest, topology, selected, git_commit=git_commit,
                              config_version=network["config_version"])
        runs[horizon] = run
        assert (run["lookback_bins"], run["horizon_bins"]) == (30, horizon)
        predictor = Predictor(deployment)
        snapshot, _ = make_v14_snapshot(predictor.config, cutoff)
        inner = snapshot["sdn"]
        inner.update(run_id=run["run_id"], snapshot_id=f"snap:qa-h{horizon}:100",
                     topology_version=topology["topology_version"],
                     topology_hash=topology["topology_hash"],
                     config_version=run["config_version"], config_hash=run["config_hash"])
        for row in inner["routing_state"]:
            row.update(run_id=run["run_id"], config_version=run["config_version"])
        for row in inner["routing_history"]:
            row["run_id"] = run["run_id"]
        inner.pop("content_hash")
        inner["content_hash"] = digest(inner)
        Snapshot.model_validate(snapshot)
        assert len(inner["history"]) == inner["valid_bin_count"] == 1440
        histories[horizon] = [(r["flow_group_id"], r["bin_index"], r["requested_mbps"]) for r in inner["history"]]

        # Synthetic clock and generous timeout isolate the wire/model contract;
        # measured latency/SLA and actual PostgreSQL READY are separate cases.
        context = build_context(run, snapshot, predictor, max_snapshot_age_s=2.0,
                                forecast_timeout_ms=30000.0, fallback_policy="skip")
        rows = predictor.predict_batch(snapshot, context, clock=lambda: tick_time)
        assert predictor.last_audit["status"] == "OK"
        assert predictor.last_audit["fallback"] is False
        assert predictor.counts["native"] == 1
        assert len(rows) == 48 * horizon
        assert all(set(r) == set(ROW_FIELDS) and type(r["forecast_start"]) is int
                   and type(r["forecast_end"]) is int for r in rows)
        groups = predictor.config["flow_group_ids"]
        assert {(r["flow_group_id"], r["forecast_start"]) for r in rows} == {
            (fg, i) for fg in groups for i in range(100, 100 + horizon)
        }

        batch = build_forecast_batch(run["run_id"], inner["snapshot_id"], rows,
                                     snapshot=snapshot, horizon_H=horizon)
        ForecastBatch.model_validate(batch)
        batches[horizon] = batch

        # Synthetic READY envelope, explicitly not an API/DB read-back.
        ready = dict(batch, status="READY", expected_rows=len(rows), actual_rows=len(rows))
        bound = ready_forecast_context(ready, run, snapshot,
                    {"run_id": run["run_id"], "state_version": inner["state_version"]},
                    tick_at_utc=stamp(tick_time))
        normalized = normalize_forecast(bound, groups, deployment)
        assert normalized["forecast_start"] == 100
        assert normalized["forecast_end"] == 100 + horizon
        means = calculate_mean_demand(normalized, groups)
        for fg in groups:
            values = [r["predicted_mbps"] for r in rows if r["flow_group_id"] == fg]
            assert len(values) == horizon
            assert means[fg] == pytest.approx(sum(values) / horizon)
        other_profile = yaml.safe_load(PROFILES[5 if horizon == 1 else 1].read_text(encoding="utf-8"))
        with pytest.raises(ContractError):
            normalize_forecast(bound, groups, ROOT / other_profile["ml_deployment_config"])

    assert histories[1] == histories[5]
    assert runs[1]["run_id"] != runs[5]["run_id"]
    assert runs[1]["config_hash"] != runs[5]["config_hash"]
    assert runs[1]["ml_config_hash"] != runs[5]["ml_config_hash"]
    assert batches[1]["forecast_batch_id"] != batches[5]["forecast_batch_id"]
