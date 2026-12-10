"""Evaluate held-out D-04 contrasts with one bootstrap unit per parent family."""

import argparse
from collections import defaultdict
from itertools import product
import json
from pathlib import Path
from statistics import mean

from testing.scripts.validate_results import percentile


METRICS = {"goodput_mbps": "unique_goodput_mbps", "loss_pp": "loss_ratio", "mlu_p95": "mlu_p95",
           "delay_p95_ms": "packet_delay_p95_ms", "applied_flows": "applied_flows"}
CONTRASTS = {"H1-M3_minus_M1": (("H1", "M3"), ("H1", "M1")),
             "H1-M3_minus_M2": (("H1", "M3"), ("H1", "M2")),
             "M3-H5_minus_H1": (("H5", "M3"), ("H1", "M3"))}
METHODS = {("H1", f"M{i}") for i in range(5)} | {("H5", "M3")}


def summarize(directory, registry, *, original_h1=None):
    expected = {s["schedule_id"]: s for s in registry["schedules"] if s["split"] == "test"}
    observations = {}
    checkouts, archives, run_ids = set(), set(), set()
    sources = [(path, False) for path in directory.rglob("protocol.json")]
    if original_h1 is not None:
        sources += [(path, True) for path in original_h1.rglob("protocol.json")]
    reused, original_checkouts = {}, set()
    h1_methods = {key for key in METHODS if key[0] == "H1"}
    paired_methods = {("H1", "M3"), ("H5", "M3")}
    for path, historical in sorted(sources):
        protocol = json.loads(path.read_bytes())
        schedule = protocol["schedule"]
        sid = schedule["schedule_id"]
        destination = reused if historical else observations
        if sid in destination or schedule != expected.get(sid) or protocol["archive_sha256"] != registry["archive_sha256"]:
            raise ValueError(f"Wrong schedule or duplicate attempt for {sid}: select one valid attempt per block")
        rows = json.loads(path.with_name("block-results.json").read_bytes())
        if historical:
            rows = [row for row in rows if row["profile"] == "H1"]
        keyed = {(r["profile"], r["method_id"]): r for r in rows}
        allowed = (h1_methods,) if historical else ((METHODS, paired_methods) if original_h1 else (METHODS,))
        if len(rows) != len(keyed) or keyed.keys() not in allowed:
            raise ValueError(f"Incomplete methods: {sid}")
        for row in rows:
            if (row["status"] != "VALID" or row["schedule_id"] != sid or row["run_id"] in run_ids
                    or row["coverage"] != {"packets": 1.0, "fabric": 1.0}
                    or row["schedule_catalog_sha256"] != registry["catalog_csv_sha256"]
                    or row["calibration_version"] != "s0-48121157660"):
                raise ValueError(f"Invalid input metrics or provenance: {sid}")
            run_ids.add(row["run_id"])
        destination[sid] = keyed
        (original_checkouts if historical else checkouts).add(protocol["checkout"])
        archives.add(protocol["family_provenance_sha256"])
    if observations.keys() != expected.keys() or len(expected) != 30 or len(checkouts) != 1 or len(archives) != 1:
        raise ValueError("Need 30 unique test blocks with one checkout and one family registry")
    paired_schedules = {sid for sid, rows in observations.items() if rows.keys() == paired_methods}
    if paired_schedules != reused.keys() or len(original_checkouts) > 1:
        raise ValueError("Each repaired pair requires one complete original H1 block")

    by_family = defaultdict(list)
    for sid, schedule in expected.items():
        by_family[schedule["parent_family_id"]].append(sid)
    if len(by_family) != 5 or any(len(schedules) != 6 for schedules in by_family.values()):
        raise ValueError("Expected five independently generated parent families and six scenarios per family")

    results = {}
    for contrast, (left, right) in CONTRASTS.items():
        results[contrast] = {}
        contrast_runs = observations if left[0] == "H5" else {**observations, **reused}
        for metric, key in METRICS.items():
            deltas = {sid: (r[left][key] - r[right][key]) * (100 if metric == "loss_pp" else 1)
                      for sid, r in contrast_runs.items()}
            family_mean = {family: mean(deltas[sid] for sid in schedules)
                           for family, schedules in sorted(by_family.items())}
            resampled = [mean(sample) for sample in product(family_mean.values(), repeat=len(family_mean))]
            results[contrast][metric] = {"mean": mean(deltas.values()),
                                         "family_bootstrap_95": [percentile(resampled, .025), percentile(resampled, .975)],
                                         "positive_pairs": sum(value > 0 for value in deltas.values()),
                                         "family_means": family_mean, "per_schedule": deltas}
    return {"checkout": next(iter(checkouts)), "family_provenance_sha256": next(iter(archives)),
            "original_h1_checkout": next(iter(original_checkouts), None), "retained_h1_blocks": len(reused),
            "schedules": 30, "runs": len(run_ids), "independent_parent_families": 5,
            "bootstrap_resamples": 3125, "contrasts": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summaries", type=Path)
    parser.add_argument("registry", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--original-h1", type=Path)
    args = parser.parse_args()
    result = summarize(args.summaries, json.loads(args.registry.read_bytes()), original_h1=args.original_h1)
    with args.output.open("x", encoding="utf-8") as report:
        report.write(json.dumps(result, indent=2) + "\n")
