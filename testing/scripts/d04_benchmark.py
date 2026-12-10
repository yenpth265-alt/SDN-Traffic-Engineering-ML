"""Run one family-tagged D-04 block on one native lab, including paired H5."""

import argparse
import json
import os
from pathlib import Path

import yaml

from integration.orchestration.launcher import required_env
from integration.orchestration.run_manifest import file_hash, read_json, require, write_new
from testing.scripts.g5_seed16_trial import OUT, SCHEDULE, benchmark_method, redact


def run(block, paired_only=False):
    provenance_path = Path("network/traffic_schedules/d04-v1/provenance.json")
    source = read_json(provenance_path)
    old = read_json(Path("testing/baselines/2026_11_30/g5_seed16_20_protocol.json"))
    optimizers = [yaml.safe_load(Path(f"configs/optimization/d04_{profile}.yaml").read_bytes())
                  for profile in ("h1", "h5")]
    require(all(config.get("calibration_version") == old["calibration_version"] and config.get("k_e")
                for config in optimizers) and optimizers[0]["k_e"] == optimizers[1]["k_e"],
            "Both D-04 profiles must use the locked calibration and fabric coefficients")
    order = next(row for row in old["review_blocks"] if row["block"] == block)
    sid = f"D04v1_{order['schedule_id']}"
    schedule = next(row for row in source["schedules"] if row["schedule_id"] == sid)
    require(schedule["split"] == "test" and file_hash(SCHEDULE) == source["catalog_csv_sha256"],
            "D-04 plan does not match the hashed holdout catalog")
    env = {**os.environ, "PYTHONPATH": str(Path.cwd())}
    required_env(env)
    topology = read_json(Path("configs/network/topology_bundle.json"))
    OUT.mkdir(exist_ok=True)
    # Alternate H5 placement across blocks to avoid fixing the horizon comparison to job order.
    methods = [("H1", method) for method in (['M3'] if paired_only else order["method_order"])]
    insert_at = methods.index(("H1", "M3")) + block % 2
    methods.insert(insert_at, ("H5", "M3"))
    write_new(OUT / "protocol.json", {
        "block": block, "checkout": env["GITHUB_SHA"], "schedule": schedule,
        "archive_sha256": source["archive_sha256"], "catalog_csv_sha256": source["catalog_csv_sha256"],
        "family_provenance_sha256": file_hash(provenance_path), "method_order": methods,
        "calibration_version": old["calibration_version"], "packet_deadline_s": old["timing"]["packet_deadline_s"],
    })
    results = []
    for profile, method in methods:
        try:
            result = benchmark_method(method, topology, env, profile=profile, schedule_id=sid,
                                      seed=schedule["seed"], catalog_sha=source["catalog_csv_sha256"],
                                      study="d04-v1", block=block, family=schedule["parent_family_id"])
        except Exception as exc:
            result = {"method_id": method, "status": "FAILED", "error": redact(str(exc), env)}
            print(f"FAIL {profile} {method}: {result['error']}", flush=True)
        results.append({**result, "profile": profile})
        (OUT / "block-results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    require(len(results) == len(methods) and all(row["status"] == "VALID" for row in results),
            "D-04 block has incomplete methods")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("block", type=int, choices=range(1, 31))
    parser.add_argument("--paired-only", action="store_true")
    args = parser.parse_args()
    run(args.block, args.paired_only)
