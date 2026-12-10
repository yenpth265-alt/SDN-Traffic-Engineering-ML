"""Stage the retrained D-04 artifacts without replacing the previous release profiles."""

import argparse
from hashlib import file_digest, sha256
import json
from pathlib import Path
import shutil

import joblib
import yaml

from ml.deployment import export_deployment, verify_deployment


def stage(catalog, training):
    source_dir = Path("network/traffic_schedules/d04-v1")
    source_dir.mkdir(exist_ok=True)
    for name in ("demand_plan.zip", "provenance.json", "schedule_families.csv"):
        target = source_dir / name
        if target.exists():
            if target.read_bytes() != (catalog / name).read_bytes():
                raise ValueError(f"Existing staged file differs: {target}")
        else:
            shutil.copyfile(catalog / name, target)
    source_hash = sha256((source_dir / "provenance.json").read_bytes()).hexdigest()
    calibrated = yaml.safe_load(Path("configs/optimization/optimization.yaml").read_bytes())
    pins = {}
    for horizon, profile in ((1, "h1"), (5, "h5")):
        artifact = Path(f"ml/saved_models/d04-v1-{profile}")
        artifact.mkdir(exist_ok=False)
        original = training / profile
        for name in ("metadata.json", "ml_config.json", "requirements-lock.txt", "validation.json", "MODEL_CARD.md"):
            shutil.copyfile(original / name, artifact / name)
        model = joblib.load(original / "model.joblib")
        joblib.dump(model, artifact / "model.joblib", compress=3)
        meta_path = artifact / "metadata.json"
        metadata = json.loads(meta_path.read_bytes())
        if metadata["data_provenance"]["family_provenance_sha256"] != source_hash or metadata["test_used_for_selection"]:
            raise ValueError(f"Wrong split provenance in {profile} model")
        with (artifact / "model.joblib").open("rb") as model_bytes:
            metadata["model_sha256"] = file_digest(model_bytes, "sha256").hexdigest()
        meta_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8", newline="\n")
        deployment_path = artifact / "deployment.yaml"
        export_deployment(artifact, deployment_path)
        selected = verify_deployment(deployment_path)
        if (selected["lookback_L"], selected["horizon_H"], selected["ma_window"], selected["epsilon"]) != (30, horizon, 5, 0):
            raise ValueError(f"Unexpected locked model settings in {profile}")

        baseline_runtime = Path("configs/experiments/runtime.yaml" if horizon == 1 else
                                "testing/baselines/2026_11_30/experimental/runtime_h5.yaml")
        runtime = yaml.safe_load(baseline_runtime.read_bytes())
        optimizer = yaml.safe_load(Path(runtime["optimization_config"]).read_bytes())
        optimizer.update({key: calibrated[key] for key in ("calibration_version", "k_e")})
        optimizer_path = Path(f"configs/optimization/d04_{profile}.yaml")
        optimizer["ml_deployment_config"] = deployment_path.as_posix()
        optimizer_path.write_text(yaml.safe_dump(optimizer, sort_keys=False), encoding="utf-8", newline="\n")
        runtime.update(ml_deployment_config=deployment_path.as_posix(), optimization_config=optimizer_path.as_posix())
        Path(f"configs/experiments/d04_{profile}.yaml").write_text(
            yaml.safe_dump(runtime, sort_keys=False), encoding="utf-8", newline="\n")
        pins[profile.upper()] = {key: selected[key] for key in ("model_sha256", "ml_config_sha256")}
    Path("configs/experiments/d04_deployments.json").write_text(
        json.dumps(pins, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("training", type=Path)
    args = parser.parse_args()
    stage(args.catalog, args.training)
