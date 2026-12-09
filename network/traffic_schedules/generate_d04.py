"""Generate the versioned D-04 demand catalog and its family provenance."""

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import random
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = ("S1", "S2a", "S2b", "S3", "S4", "S5")
NAMESPACE = "sdn-te-d04-v1"
FIELDS = ("schedule_id", "scenario_id", "seed", "split", "parent_family_id",
          "time_offset_s", "flow_group_id", "requested_mbps", "pre_clip_mbps")
CAP = 10.0


def hash_file(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def key(label):
    return hashlib.sha256(f"{NAMESPACE}/{label}".encode("ascii")).hexdigest()


def make_family(seed, flows, hosts):
    family_key = key(str(seed))
    rng = random.Random(int(family_key, 16))
    order = list(hosts)
    rng.shuffle(order)
    bursts, start = [], 0
    while start < 420:
        start += rng.randint(30, 60)
        bursts.append({"start": start, "end": start + rng.randint(10, 30),
                       "flows": sorted(rng.sample(sorted(flows), 4))})
    return {"id": f"d04v1-{family_key[:24]}", "parent_key_sha256": family_key,
            "seed": seed, "base_weights": {flow: rng.randrange(500, 1501) for flow in sorted(flows)},
            "hotspot_order": order, "sin_period_s": rng.randint(120, 300),
            "sin_phase_s": rng.randrange(120), "s1_rho": (0.4, 0.6, 0.8, 1.0)[(seed - 1) % 4],
            "bursts": bursts}


def bounded_demands(scenario, family, t, flows, fabric, capacity):
    measured_t = max(0, t - 60)
    periodic = 0.6 + 0.3 * math.sin(math.tau * (measured_t + family["sin_phase_s"]) / family["sin_period_s"])
    rho = {"S1": family["s1_rho"], "S2a": 0.3 + 0.6 * measured_t / 359,
           "S2b": periodic, "S3": 0.5, "S4": 0.5, "S5": periodic}[scenario]
    base = family["base_weights"]
    scale = rho / max(sum(base[f] for f in members) / capacity[link] for link, members in fabric.items())
    demand = {f: weight * scale for f, weight in base.items()}
    if scenario in ("S3", "S5"):
        order = family["hotspot_order"]
        hot = order[(measured_t // 120) % len(order)]
        hot_flows = [f for f, (_, dst) in flows.items() if dst == hot]
        hot_scale = 9.0 / sum(demand[f] for f in hot_flows)
        for f in hot_flows:
            demand[f] *= hot_scale
    if scenario in ("S4", "S5"):
        for burst in family["bursts"]:
            if burst["start"] <= measured_t < burst["end"]:
                for f in burst["flows"]:
                    demand[f] *= 3

    sent, received = Counter(), Counter()
    for f, (src, dst) in flows.items():
        sent[src] += demand[f]
        received[dst] += demand[f]
    # Downward quantization keeps both host caps true even after writing the CSV.
    clipped = {f: math.floor(10000 * demand[f] * min(1, CAP / sent[src], CAP / received[dst])) / 10000
               for f, (src, dst) in flows.items()}
    actual_rho = max(sum(clipped[f] for f in members) / capacity[link] for link, members in fabric.items())
    return demand, clipped, actual_rho


def generate(topology_path, allocations_path, output):
    topology = json.loads(topology_path.read_bytes())
    allocations = json.loads(allocations_path.read_bytes())["seed_allocations"]
    assert Counter(a["split"] for a in allocations) == {"train": 10, "validation": 5, "test": 5}
    assert len({a["seed"] for a in allocations}) == 20
    flows = {row["flow_group_id"]: (row["src_host"], row["dst_host"])
             for row in sorted(topology["flow_groups"], key=lambda r: r["flow_group_id"])}
    assert len(flows) == 48
    capacity = {row["link_id"]: row["capacity_mbps"] for row in topology["links"] if row["is_fabric"]}
    paths = {p["path_id"]: p["fabric_link_ids"] for p in topology["candidate_paths"]}
    fabric = defaultdict(list)
    for path in topology["initial_paths"]:
        for link in paths[path["initial_path_id"]]:
            fabric[link].append(path["flow_group_id"])

    output.mkdir(parents=True, exist_ok=False)
    archive = output / "demand_plan.zip"
    member = ZipInfo("demand_plan.csv", date_time=(1980, 1, 1, 0, 0, 0))
    member.compress_type = ZIP_DEFLATED
    families, catalog = [], []
    with ZipFile(archive, "x") as zip_file, zip_file.open(member, "w") as raw:
        with io.TextIOWrapper(raw, encoding="utf-8", newline="") as csv_file:
            writer = csv.writer(csv_file, lineterminator="\n")
            writer.writerow(FIELDS)
            for allocation in sorted(allocations, key=lambda r: r["seed"]):
                seed, split = allocation["seed"], allocation["split"]
                family = make_family(seed, flows, sorted(h["host_id"] for h in topology["hosts"]))
                families.append({**family, "split": split})
                for scenario in SCENARIOS:
                    sid = f"D04v1_{scenario}_seed{seed:02d}"
                    fingerprint, rhos = hashlib.sha256(), []
                    for t in range(420):
                        original, clipped, rho = bounded_demands(scenario, family, t, flows, fabric, capacity)
                        for f in flows:
                            value = f"{clipped[f]:.4f}"
                            fingerprint.update(f"{value}\n".encode("ascii"))
                            writer.writerow((sid, scenario, seed, split, family["id"], t, f,
                                             value, f"{original[f]:.4f}"))
                        if t >= 60:
                            rhos.append(rho)
                    catalog.append({"schedule_id": sid, "scenario_id": scenario, "seed": seed, "split": split,
                                    "parent_family_id": family["id"], "content_sha256": fingerprint.hexdigest(),
                                    "measurement_initial_fabric_rho_min": round(min(rhos), 6),
                                    "measurement_initial_fabric_rho_max": round(max(rhos), 6)})

    assert len({r["content_sha256"] for r in catalog}) == 120
    with ZipFile(archive) as zip_file, zip_file.open(member.filename) as source:
        csv_hash = hashlib.file_digest(source, "sha256").hexdigest()
    manifest = {"generator": NAMESPACE, "generator_sha256": hash_file(Path(__file__)),
                "topology_sha256": hash_file(topology_path), "seed_allocations_sha256": hash_file(allocations_path),
                "archive_sha256": hash_file(archive), "catalog_csv_sha256": csv_hash,
                "warmup_seconds": 60, "measurement_seconds": 360, "max_host_mbps_each_direction": CAP,
                "families": families, "schedules": catalog}
    (output / "provenance.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
    with (output / "schedule_families.csv").open("x", encoding="utf-8", newline="") as f:
        names = FIELDS[:5]
        writer = csv.DictWriter(f, names, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(catalog)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    result = generate(ROOT / "configs/network/topology_bundle.json",
                      ROOT / "configs/experiments/runner_manifest.json", args.out)
    print(f"{len(result['schedules'])} schedules, {len(result['families'])} parent families; {result['archive_sha256']}")
