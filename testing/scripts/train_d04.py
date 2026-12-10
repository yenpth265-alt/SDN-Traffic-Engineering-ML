"""Train H1 and H5 from one family-separated D-04 bundle."""

import argparse
import hashlib
import json
from pathlib import Path

from ml.preprocessing.bundle import prepare_bundle
from ml.preprocessing.schedule import import_schedule
from ml.training.train import train
from ml.validation.evaluate import evaluate


def run(dataset, output):
    manifest_path = dataset / "provenance.json"
    manifest = json.loads(manifest_path.read_bytes())
    catalog = Path("configs/network/flow_groups.csv")
    families = {item["id"]: item for item in manifest["families"]}
    schedules = {item["schedule_id"]: item for item in manifest["schedules"]}
    if len(families) != 20 or len(schedules) != 120:
        raise ValueError("D-04 requires 20 family records and 120 unique schedules")
    output.mkdir(parents=True, exist_ok=False)
    source = output / "source"
    import_schedule(dataset / "demand_plan.zip", Path("configs/experiments/runner_manifest.json"),
                    catalog, source, 60, 360)
    run_path = source / "runs.json"
    records = json.loads(run_path.read_bytes())
    provenance = records["provenance"]
    if provenance["schedule_sha256"] != manifest["archive_sha256"]:
        raise ValueError("D-04 ZIP differs from the family provenance")
    if {row["schedule_id"] for row in records["runs"]} != schedules.keys():
        raise ValueError("D-04 source and registry contain different schedule IDs")
    for row in records["runs"]:
        registered = schedules[row["schedule_id"]]
        family = families[row["parent_family_id"]]
        if (any(row[k] != registered[k] for k in ("scenario_id", "seed", "split", "parent_family_id"))
                or family["split"] != row["split"] or family["seed"] != row["seed"]):
            raise ValueError(f"D-04 parent family mismatch for {row['schedule_id']}")
    provenance.update(family_policy="Explicit generated parent families assigned to splits before windowing",
                      family_provenance_sha256=hashlib.sha256(manifest_path.read_bytes()).hexdigest())
    run_path.write_text(json.dumps(records, indent=2) + "\n", encoding="utf-8", newline="\n")
    bundle = output / "bundle"
    prepared = prepare_bundle(source / "history.csv", run_path, catalog, bundle, 30, 5, 5)
    print(f"Shared D-04 training bundle: {prepared['counts']}", flush=True)
    for profile in ("h1", "h5"):
        model = output / profile
        train(bundle, Path(f"configs/ml/d04_{profile}.yaml"), model)
        print(f"D-04 {profile.upper()} training complete", flush=True)
    for profile in ("h1", "h5"):
        evaluate(bundle, output / profile, output / f"evaluation-{profile}")
        print(f"D-04 {profile.upper()} held-out evaluation complete", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    run(args.dataset, args.out)
