"""Test-only F06 model faults and F07 launcher startup probes."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from integration.orchestration.readback import read_cursor
from integration.orchestration.run_manifest import read_json, require
from testing.scripts.check_input_fault_pilot import read_target


INVALID_OUTPUTS = {35: "NaN", 40: "Inf", 45: "shape", 50: "offset_type", 55: "missing_row"}


def install_invalid_outputs(predictor):
    import numpy as np
    real_predict = predictor.predict_batch

    class FaultOutput:
        def __init__(self, variant):
            self.variant = variant

        def predict(self, features):
            if self.variant == "shape":
                return np.zeros(len(features) - 1)
            return np.full(len(features), float(self.variant))

    def predict(snapshot, context, **kwargs):
        cutoff = snapshot["sdn"]["cutoff_offset_s"]
        variant = INVALID_OUTPUTS.get(cutoff)
        if variant is None:
            return real_predict(snapshot, context, **kwargs)
        if variant in {"offset_type", "missing_row"}:
            rows = real_predict(snapshot, context, **kwargs)
            if variant == "missing_row":
                return rows[:-1]
            rows[0]["forecast_start"] = float(rows[0]["forecast_start"])
            return rows
        original = predictor.model
        predictor.model = FaultOutput(variant)
        try:
            return real_predict(snapshot, context, **kwargs)
        finally:
            predictor.model = original

    predictor.predict_batch = predict
    return INVALID_OUTPUTS


def check_forecast_faults(directory):
    manifest = read_json(directory / "manifest.json")
    evidence = read_json(directory / "launcher_evidence.json")
    state = read_json(directory / "execution_status.json")
    ticks = {row["cutoff"]: row for row in read_json(directory / "control_ticks.json")}
    run_id = manifest["run_id"]
    require(run_id == evidence["run_id"] and manifest["git_commit"] == os.environ["CANDIDATE"]
            and evidence["input_fault"]["fault_id"] == "F06"
            and evidence["delivery_verified"] and evidence["control"]["status"] == "VERIFIED"
            and state["execution_status"] == "FINALIZED"
            and not any(state.get(k) for k in ("pending_decisions", "pending_apply", "pending_audit",
                                              "pending_ml", "network_delivery_pending")),
            "Native F06 run or terminal evidence is missing")
    verdicts = []
    for cutoff, variant in INVALID_OUTPUTS.items():
        tick = ticks[cutoff]
        stages = {stage["name"] for stage in tick["stages"]}
        require(tick["status"] == "SKIPPED_FORECAST" and "FORECAST" in stages
                and not stages & {"FORECAST_READY", "OPTIMIZATION"}
                and tick["snapshot_quality"] == "VALID" and not tick.get("decision_batch_id"),
                f"F06 did not stop at the Forecast stage at cutoff {cutoff}")
        snapshots, forecasts, decisions, _ = read_target(run_id, cutoff)
        require(len(snapshots) == 1 and forecasts == decisions == 0, "Unexpected native F06 PostgreSQL rows")
        snapshot_id = snapshots[0]["snapshot_id"]
        with read_cursor() as cur:
            cur.execute("""
                SELECT detail FROM public.events WHERE run_id = %s AND event_type = 'ML_FORECAST_SKIPPED'
                AND detail->>'snapshot_id' = %s
            """, (run_id, snapshot_id))
            events = [row["detail"] for row in cur.fetchall()]
        event, = events
        reason = event["reason"]
        expected = {
            "NaN": "missing/NaN/infinite", "Inf": "missing/NaN/infinite", "shape": "RF output shape mismatch",
            "offset_type": "Forecast offsets must be strict integers",
            "missing_row": "Forecast must contain exactly 48 x H rows",
        }[variant]
        require(event["status"] == "INVALID" and reason.startswith("FORECAST_INVALID:") and expected in reason,
                f"F06 audit did not record {variant} at cutoff {cutoff}")
        resumed = next((t for c, t in ticks.items() if cutoff < c <= cutoff + 3
                        and t.get("optimization_remaining_ms") is not None), None)
        require(resumed is not None and resumed["state_version"] == tick["state_version"],
                "Optimization did not resume with the same routing version after F06")
        verdicts.append({"cutoff": cutoff, "variant": variant, "snapshot_id": snapshot_id,
                         "audit": event, "postgresql_forecasts": forecasts,
                         "postgresql_decisions": decisions, "runner_status": tick["status"],
                         "routing_version": tick["state_version"], "resumed_at_cutoff": resumed["cutoff"]})
    return {"run_id": run_id, "checkout": manifest["git_commit"], "verdicts": verdicts}


def check_launcher_startup(plan_path, approval_path):
    import yaml
    plan = read_json(plan_path)
    runtime = yaml.safe_load(Path(plan["runtime_profile"]).read_bytes())
    path = Path(runtime["ml_deployment_config"])
    original = path.read_bytes()
    selected = yaml.safe_load(original)
    command = [sys.executable, "-m", "integration.orchestration.launcher", str(plan_path),
               "--execute", "--approval-file", str(approval_path)]
    faults = {"model_sha256": "0" * 64, "ml_config_sha256": "0" * 64,
              "lookback_L": 29, "model_version": "f07-invalid"}
    result = []
    try:
        for field, value in faults.items():
            path.write_text(yaml.safe_dump({**selected, field: value}), encoding="utf-8")
            child = subprocess.run(command, capture_output=True, text=True, timeout=20)
            diagnostic = f"Deployment {field} differs from baseline"
            require(child.returncode != 0 and diagnostic in child.stderr
                    and not (plan_path.parent / "manifest.json").exists()
                    and not any((plan_path.parent / "raw").iterdir())
                    and not any((plan_path.parent / "state").iterdir()),
                    f"F07 {field} was not rejected before launcher startup: {child.stderr}")
            result.append({"case": field, "exit_code": child.returncode, "diagnostic": diagnostic,
                           "stdout": child.stdout, "stderr": child.stderr, "native_started": False})
    finally:
        path.write_bytes(original)
    return {"checkout": plan["git_commit"], "config_hash": plan["config_hash"], "run_id": plan["run_id"],
            "command": command, "cases": result}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--approval", type=Path)
    args = parser.parse_args()
    if args.plan:
        result = check_launcher_startup(args.plan, args.approval)
        out = args.plan.parent / "f07_startup_verdict.json"
    else:
        out = Path("pilot_evidence/f06_verdict.json")
        result = check_forecast_faults(out.parent)
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
