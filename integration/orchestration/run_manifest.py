"""Prepare a reproducible launch plan; bind real UTC origins without changing its hash."""
import argparse
import csv
import hashlib
import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import subprocess
import uuid

try:
    import yaml
except ImportError:
    yaml = None

from integration.orchestration.network_delivery import base_origin, check_delivery
from network.traffic_generator.common import compute_config_hash

BASELINE = "4aca4e3dce888f56c961f56b2d3ff697fbb56103"
BASE_DIR = Path("testing/baselines/2026_11_30")
SCHEMA = "runner_manifest_v1"
PROFILES = {"H1": Path("configs/experiments/runtime.yaml"),
            "H5": BASE_DIR / "experimental/runtime_h5.yaml"}
NETWORK_FILES = ("config.yaml", "links.csv", "flow_groups.csv", "candidate_paths.csv",
                 "initial_paths.csv", "hosts_config.csv", "topology_bundle.json")
METHODS = {"M0": "static", "M1": "persistence", "M2": "moving_average",
           "M3": "rf", "M4": "oracle_schedule"}
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def read_yaml(path):
    require(yaml is not None, "PyYAML is required")
    obj = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    require(isinstance(obj, dict), f"Expected YAML mapping: {path}")
    return obj


def file_hash(path):
    sha = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)
    return sha.hexdigest()


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def utc(value):
    require(isinstance(value, str), "Explicit UTC timestamp required")
    value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(value.utcoffset() == timedelta(0), "UTC-aware timestamp required")
    return value


def stamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def safe_path(path, root=Path(".")):
    root = root.resolve()
    absolute = (root / path).resolve()
    require(absolute.is_relative_to(root), "Path must be inside repository")
    return absolute.relative_to(root).as_posix()


def write_new(path, data):
    path = Path(path)
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(data, stream, indent=2, ensure_ascii=False, allow_nan=False)
        stream.write("\n")


def baseline_manifest(root):
    b = read_json(root / BASE_DIR / "baseline_manifest.json")
    require(b["baseline"]["git_commit"] == BASELINE, "Unexpected QA baseline")
    return b


def pinned_profile(root, profile, study=None):
    b = baseline_manifest(root)["config"]
    require(profile in PROFILES, "Choose H1 or H5 explicitly")
    require(study in (None, "d04-v1"), "Unknown benchmark study")
    runtime_path = PROFILES[profile] if study is None else Path(f"configs/experiments/d04_{profile.lower()}.yaml")
    runtime = read_yaml(root / runtime_path)
    selected = read_yaml(root / runtime["ml_deployment_config"])
    opt = read_yaml(root / runtime["optimization_config"])
    net_dir = root / runtime["network_config_dir"]
    topology = read_json(net_dir / "topology_bundle.json")
    network = read_yaml(net_dir / "config.yaml")
    expected = b["model"] if profile == "H1" else b["experimental_h5"]
    if study == "d04-v1":
        locked = read_json(root / "configs/experiments/d04_deployments.json")[profile]
        expected = {**expected, **{key: locked[key] for key in ("model_sha256", "ml_config_sha256")}}
    for key in ("lookback_L", "horizon_H", "model_version", "model_sha256", "ml_config_sha256"):
        require(selected[key] == expected[key], f"Deployment {key} differs from baseline")
    require(selected["delta_s"] == 1 and selected["ma_window"] == 5 and
            selected["epsilon"] == 0 and selected["baseline_epsilon"] == 0, "Unexpected ML settings")
    require(opt.get("H", selected["horizon_H"]) == selected["horizon_H"] and
            opt["ml_deployment_config"] == runtime["ml_deployment_config"], "Optimizer/ML profile mismatch")
    require(runtime["first_tick_policy"] == b["first_tick_policy"] and
            runtime["fallback_policy"] == b["fallback_policy"], "Unsupported tick/fallback profile")
    for key, value in b["runtime_development_profile"].items():
        if key != "measured_sla":
            require(runtime[key] == value, f"Development timing {key} differs from baseline")
    require(network["network_config_hash"] == b["network_config_hash"] and
            network["config_version"] == opt["config_version"] == b["network_config_version"],
            "Network configuration version/hash mismatch")
    core = {key: topology[key] for key in ("schema_version", "topology_version", "hosts", "switches",
            "links", "flow_groups", "candidate_paths", "initial_paths")}
    topo_hash = hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    require(topo_hash == topology["topology_hash"] == b["topology_hash"] and
            topology["topology_version"] == opt["topology_version"] == b["topology_version"],
            "Topology digest/version mismatch")
    facts = {"hosts": len(topology["hosts"]), "switches": len(topology["switches"]),
             "flow_groups": len(topology["flow_groups"]), "candidate_paths": len(topology["candidate_paths"]),
             "directed_links": len(topology["links"]),
             "fabric_directed_links": sum(x["is_fabric"] for x in topology["links"])}
    require(all(facts[k] == b[k] for k in facts), "Topology cardinality differs from baseline")
    for key in ("TH", "N", "h", "T_hold", "B", "lambda_weight", "deadline_ms", "apply_guard_ms"):
        require(opt[key] == b["optimization"][key], f"Optimizer setting {key} differs from baseline")
    require(opt["C_e"] == b["optimization"]["C_e_default"], "Optimizer C_e differs from baseline")
    return b, runtime, selected, topology, network


def inspect_schedule(path, schedule_id, seed, topology, b):
    """Only validate declared schedule identity/coverage; never feed demand to M1-M3."""
    require(path.suffix.lower() == ".csv", "Network sender requires an extracted CSV")
    require(type(seed) is int and seed >= 0, "Invalid seed")
    split = next((k for k in ("train", "validation", "test") if seed in b["seed_template"][k]), None)
    require(split is not None, "Seed is outside baseline candidate allocation")
    groups = {x["flow_group_id"] for x in topology["flow_groups"]}
    total = b["warmup_s"] + b["measurement_s"]
    seen = set()
    identity = None
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"schedule_id", "scenario_id", "seed", "split", "time_offset_s",
                    "flow_group_id", "requested_mbps"}
        require(required <= set(reader.fieldnames or []), "Invalid schedule CSV schema")
        for row in reader:
            if row["schedule_id"] != schedule_id:
                continue
            candidate = (row["scenario_id"], row.get("parent_family_id") or f"seed_family_{seed}")
            require(bool(candidate[0]) and (identity is None or identity == candidate),
                    "Inconsistent schedule scenario/family")
            identity = candidate
            require(int(row["seed"]) == seed and row["split"] == split, "Schedule seed/split mismatch")
            offset = int(row["time_offset_s"])
            group = row["flow_group_id"]
            value = float(row["requested_mbps"])
            require(0 <= offset < total and group in groups and math.isfinite(value) and value >= 0,
                    "Invalid schedule row")
            require((offset, group) not in seen, "Duplicate schedule row")
            seen.add((offset, group))
    require(len(seen) == total * len(groups) and identity is not None, "Incomplete schedule coverage")
    return {"schedule_id": schedule_id, "scenario_id": identity[0], "parent_family_id": identity[1],
            "seed": seed, "split": split, "schedule_sha256": file_hash(path),
            "seed_family_locked": False, "schedule_rows": len(seen)}


def optimizer_hash(root, runtime, selected):
    from optimization.config_loader import DEFAULT_OPTIMIZATION_CONFIG, compute_config_hash
    cfg = dict(DEFAULT_OPTIMIZATION_CONFIG)
    cfg.update(read_yaml(root / runtime["optimization_config"]))
    cfg.update(H=selected["horizon_H"], model_sha256=selected["model_sha256"],
               ml_config_sha256=selected["ml_config_sha256"], delta_s=selected["delta_s"])
    return compute_config_hash(cfg)


def compute_run_hash(root, manifest):
    # Fixed before SDN bootstrap. Actual UTC origins are appended afterwards.
    # Use Network's canonical file algorithm; never substitute optimizer/model hash.
    paths = [safe_path(p, root) for p in manifest["config_files"]]
    return compute_config_hash(paths, manifest=manifest["config_hash_inputs"],
                               base_dir=root, prefix="")


def bind_study_schedule(root, study, identity):
    if study == "d04-v1":
        registry = read_json(root / "network/traffic_schedules/d04-v1/provenance.json")
        record = next((row for row in registry["schedules"] if row["schedule_id"] == identity["schedule_id"]), None)
        require(record is not None and identity["schedule_sha256"] == registry["catalog_csv_sha256"] and
                all(record[key] == identity[key] for key in ("scenario_id", "seed", "split", "parent_family_id")),
                "D-04 schedule/family differs from approved study registry")
        identity["seed_family_locked"] = True
    return identity


def create_plan(root, *, profile, method_id, seed, schedule_file, schedule_id,
                execution_mode, data_mode, data_base_url=None, sdn_base_url=None,
                release_url=None, telemetry_url=None, run_id=None, source_checkout=None, study=None):
    root = Path(root).resolve()
    b, runtime, selected, topology, network = pinned_profile(root, profile, study)
    if source_checkout is None:
        source_checkout = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    require(re.fullmatch(r"[0-9a-f]{40}", source_checkout), "Full Git checkout SHA required")
    require(method_id in METHODS and data_mode in ("live", "calibration", "benchmark", "oracle"),
            "Invalid method/mode")
    require((method_id == "M4") == (data_mode == "oracle"), "M4 is oracle-only")
    require(profile != "H5" or method_id == "M3", "H5 experimental lane currently restricts method to M3")
    require(isinstance(schedule_id, str) and SAFE_ID.fullmatch(schedule_id), "Invalid schedule ID")
    schedule_file = safe_path(schedule_file, root)
    identity = bind_study_schedule(root, study, inspect_schedule(root / schedule_file, schedule_id, seed, topology, b))
    if data_mode in ("benchmark", "oracle"):
        require(identity["split"] == "test", "Benchmark/oracle requires test split")
    run_id = run_id or f"runner-{profile.lower()}-{method_id.lower()}-{uuid.uuid4().hex}"
    require(SAFE_ID.fullmatch(run_id) and run_id not in (".", ".."), "Invalid run_id")
    run_dir = Path("experiments/runs") / run_id
    runtime["data_base_url"] = data_base_url or runtime["data_base_url"]
    runtime["sdn_base_url"] = sdn_base_url or runtime["sdn_base_url"]
    base_origin(runtime["data_base_url"])
    base_origin(runtime["sdn_base_url"])
    delivery = check_delivery(execution_mode, runtime["data_base_url"], release_url, telemetry_url)
    runtime.update(telemetry_jsonl=(run_dir / "raw/link_samples.jsonl").as_posix(),
                   network_outbox_dir=(run_dir / "raw").as_posix(),
                   state_dir=(run_dir / "state").as_posix())
    paths = [f"{runtime['network_config_dir']}/{p}" for p in NETWORK_FILES] + [
        runtime["optimization_config"], runtime["ml_deployment_config"],
        (run_dir / "runtime.yaml").as_posix()]
    paths = [safe_path(p, root) for p in paths]
    phases = dict(warmup_seconds=b["warmup_s"], measurement_seconds=b["measurement_s"],
                  drain_seconds=b["drain_s_profile"])
    pair_inputs = {**identity, "method_id": method_id, "mode": data_mode,
                   "topology_hash": topology["topology_hash"], "network_config_hash": network["network_config_hash"],
                   "phases": phases, "delta_s": selected["delta_s"]}
    opt_hash = optimizer_hash(root, runtime, selected)
    spec = {"baseline_commit": BASELINE, "git_commit": source_checkout, "execution_identity": run_id,
            "method_id": method_id, "mode": data_mode, "execution_mode": execution_mode,
            "schedule_id": schedule_id, "seed": seed, "schedule_sha256": identity["schedule_sha256"],
            "parent_family_id": identity["parent_family_id"], "split": identity["split"],
            "topology_hash": topology["topology_hash"], "network_config_hash": network["network_config_hash"],
            "config_version": network["config_version"], "phases": phases, "profile": profile,
            "lookback_L": selected["lookback_L"], "horizon_H": selected["horizon_H"], "delta_s": selected["delta_s"],
            "model_sha256": selected["model_sha256"], "ml_config_hash": selected["ml_config_sha256"],
            "optimizer_config_hash": opt_hash, "first_tick_policy": runtime["first_tick_policy"], "fallback_policy": runtime["fallback_policy"],
            "release_url": release_url, "telemetry_url": telemetry_url}
    manifest = {"schema_version": SCHEMA, "status": "PREPARED_NOT_STARTED",
                "run_id": run_id, "baseline_commit": BASELINE, "git_commit": source_checkout, **identity,
                "scope": "H1_DEFAULT" if profile == "H1" else "H5_EXPERIMENTAL_NOT_APPROVED",
                "profile": profile, "method_id": method_id, "method": method_id, "forecast_method": METHODS[method_id],
                "mode": data_mode, "execution_mode": execution_mode, "schedule_file": schedule_file,
                "phases": phases, "topology_version": topology["topology_version"], "topology_hash": topology["topology_hash"],
                "network_config_hash": network["network_config_hash"], "config_version": network["config_version"],
                "model_version": selected["model_version"], "model_sha256": selected["model_sha256"],
                "ml_config_hash": selected["ml_config_sha256"], "optimizer_config_hash": opt_hash, "lookback_bins": selected["lookback_L"],
                "horizon_bins": selected["horizon_H"], "delta_s": selected["delta_s"],
                "expected_history_rows": 48 * selected["lookback_L"], "expected_forecast_rows": 48 * selected["horizon_H"],
                "first_eligible_cutoff": selected["lookback_L"], "pair_id": digest(pair_inputs),
                "delivery": {**delivery, "release_url": release_url, "telemetry_url": telemetry_url},
                "config_files": paths, "config_hash_inputs": spec, "runtime_profile": paths[-1],
                "run_started_at_utc": None, "traffic_started_at_utc": None, "measurement_started_at_utc": None,
                "origin_state": "UNBOUND", "gate": "G2_PREPARATION_ONLY"}
    calibration = read_yaml(root / runtime["optimization_config"]).get("calibration_version")
    if study:
        manifest["scope"] = "D04_V1_BENCHMARK"
        manifest["study"] = spec["study"] = study
    if calibration:
        manifest["calibration_version"] = spec["calibration_version"] = calibration
    directory = root / run_dir
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "raw").mkdir()
    (directory / "state").mkdir()
    with (directory / "runtime.yaml").open("x", encoding="utf-8", newline="\n") as stream:
        yaml.safe_dump(runtime, stream, sort_keys=True)
    manifest["config_hash"] = compute_run_hash(root, manifest)
    write_new(directory / "manifest.plan.json", manifest)
    return manifest


def validate_plan(root, manifest):
    root = Path(root).resolve()
    require(manifest.get("schema_version") == SCHEMA and manifest.get("baseline_commit") == BASELINE,
            "Invalid Runner manifest schema/baseline")
    require(SAFE_ID.fullmatch(manifest["run_id"]), "Invalid run ID")
    study = manifest.get("study")
    require(study == manifest["config_hash_inputs"].get("study"), "Benchmark study binding mismatch")
    b, template, selected, topology, network = pinned_profile(root, manifest["profile"], study)
    runtime_path = f"experiments/runs/{manifest['run_id']}/runtime.yaml"
    expected_paths = [f"{template['network_config_dir']}/{p}" for p in NETWORK_FILES] + [
        template["optimization_config"], template["ml_deployment_config"], runtime_path]
    require(manifest["runtime_profile"] == runtime_path and manifest["config_files"] == expected_paths,
            "Runtime/config file binding mismatch")
    require(manifest["config_hash"] == compute_run_hash(root, manifest), "Run config_hash mismatch")
    spec = manifest["config_hash_inputs"]
    calibration = read_yaml(root / template["optimization_config"]).get("calibration_version")
    require(manifest.get("calibration_version") == spec.get("calibration_version") == calibration,
            "Calibration version differs from the pinned optimizer config")
    for field in ("baseline_commit", "git_commit", "method_id", "mode", "execution_mode", "schedule_id", "seed",
                  "schedule_sha256", "parent_family_id", "split", "topology_hash", "network_config_hash",
                  "config_version", "phases", "profile", "delta_s", "model_sha256", "ml_config_hash",
                  "optimizer_config_hash"):
        require(manifest[field] == spec[field], f"Manifest/spec mismatch: {field}")
    require(manifest["run_id"] == spec["execution_identity"] and
            manifest["lookback_bins"] == spec["lookback_L"] == selected["lookback_L"] and
            manifest["horizon_bins"] == spec["horizon_H"] == selected["horizon_H"],
            "Manifest run or horizon mismatch")
    require(manifest["model_sha256"] == selected["model_sha256"] and
            manifest["model_version"] == selected["model_version"] and
            manifest["ml_config_hash"] == selected["ml_config_sha256"] and
            manifest["topology_hash"] == topology["topology_hash"] and
            manifest["topology_version"] == topology["topology_version"] and
            manifest["network_config_hash"] == network["network_config_hash"] and
            manifest["config_version"] == network["config_version"], "Pinned metadata mismatch")
    require(manifest["method_id"] in METHODS and
            manifest["method"] == manifest["method_id"] and
            manifest["forecast_method"] == METHODS[manifest["method_id"]] and
            (manifest["method_id"] == "M4") == (manifest["mode"] == "oracle") and
            (manifest["profile"] != "H5" or manifest["method_id"] == "M3"), "Method binding mismatch")
    require(manifest["phases"] == dict(warmup_seconds=b["warmup_s"],
            measurement_seconds=b["measurement_s"], drain_seconds=b["drain_s_profile"]),
            "Phase settings differ from baseline")
    identity = bind_study_schedule(root, study, inspect_schedule(
        root / safe_path(manifest["schedule_file"], root), manifest["schedule_id"], manifest["seed"], topology, b))
    require(all(manifest[k] == v for k, v in identity.items()), "Schedule identity/bytes changed")
    if manifest["mode"] in ("benchmark", "oracle"):
        require(identity["split"] == "test", "Benchmark/oracle requires test split")
    pair_inputs = {**identity, "method_id": manifest["method_id"], "mode": manifest["mode"],
                   "topology_hash": topology["topology_hash"], "network_config_hash": network["network_config_hash"],
                   "phases": manifest["phases"], "delta_s": selected["delta_s"]}
    require(manifest["pair_id"] == digest(pair_inputs), "Paired study identity mismatch")
    require(manifest["expected_history_rows"] == 48 * selected["lookback_L"] and
            manifest["expected_forecast_rows"] == 48 * selected["horizon_H"] and
            manifest["first_eligible_cutoff"] == selected["lookback_L"], "Forecast cardinality/cutoff mismatch")
    if manifest["origin_state"] == "UNBOUND":
        require(manifest["status"] == "PREPARED_NOT_STARTED" and all(manifest[k] is None for k in
            ("run_started_at_utc", "traffic_started_at_utc", "measurement_started_at_utc")), "Unbound origins not null")
    else:
        require(manifest["origin_state"] == "LAUNCHER_UTC" and manifest["status"] == "ORIGINS_BOUND_NOT_EXECUTED",
                "Invalid origin state")
        start, traffic, measurement = [utc(manifest[k]) for k in
            ("run_started_at_utc", "traffic_started_at_utc", "measurement_started_at_utc")]
        require(start <= traffic and measurement == traffic + timedelta(seconds=b["warmup_s"]),
                "Invalid bound origins")
    runtime = read_yaml(root / runtime_path)
    require(set(runtime) == set(template), "Unexpected runtime settings")
    for k in template:
        if k not in ("data_base_url", "sdn_base_url", "telemetry_jsonl", "network_outbox_dir", "state_dir"):
            require(runtime[k] == template[k], f"Runtime profile setting mismatch: {k}")
    base_origin(runtime["data_base_url"])
    base_origin(runtime["sdn_base_url"])
    run_dir = f"experiments/runs/{manifest['run_id']}"
    require(runtime["telemetry_jsonl"] == f"{run_dir}/raw/link_samples.jsonl" and
            runtime["network_outbox_dir"] == f"{run_dir}/raw" and runtime["state_dir"] == f"{run_dir}/state",
            "Run log/state paths not isolated")
    require(manifest["optimizer_config_hash"] == optimizer_hash(root, runtime, selected),
            "Optimizer hash mismatch")
    require(manifest["delivery"]["release_url"] == spec["release_url"] and
            manifest["delivery"]["telemetry_url"] == spec["telemetry_url"], "Delivery binding mismatch")
    delivery = check_delivery(manifest["execution_mode"], runtime["data_base_url"],
                              spec["release_url"], spec["telemetry_url"])
    require(all(manifest["delivery"][k] == v for k, v in delivery.items()), "Delivery mode mismatch")
    return runtime


def compare_pair(root, h1, h5):
    r1, r5 = validate_plan(root, h1), validate_plan(root, h5)
    require(h1["profile"] == "H1" and h5["profile"] == "H5" and h1["method_id"] == h5["method_id"] == "M3",
            "Pair must be M3/H1 then M3/H5")
    require(h1["pair_id"] == h5["pair_id"] and h1["execution_mode"] == h5["execution_mode"],
            "Pair must share schedule, seed, phases, topology and method")
    for field in ("run_id", "config_hash", "model_sha256", "ml_config_hash", "optimizer_config_hash"):
        require(h1[field] != h5[field], f"Pair {field} must differ")
    for field in ("data_base_url", "sdn_base_url", "first_tick_policy", "fallback_policy", "http_timeout_s",
                  "snapshot_wait_s", "forecast_timeout_ms", "apply_max_polls", "drain_timeout_s"):
        require(r1[field] == r5[field], f"Paired runtime differs: {field}")
    require(h1["delivery"] == h5["delivery"], "Paired delivery configuration differs")
    return {"pair_id": h1["pair_id"], "H1": h1["run_id"], "H5": h5["run_id"],
            "contract": "MATCHED_PAIR", "benchmark_authorized": False}


def bind_origins(root, plan, run_started_at_utc, traffic_started_at_utc):
    root = Path(root).resolve()
    require(plan.get("status") == "PREPARED_NOT_STARTED" and plan["origin_state"] == "UNBOUND",
            "Only an unbound launch plan may be finalized")
    validate_plan(root, plan)
    start, traffic = utc(run_started_at_utc), utc(traffic_started_at_utc)
    require(start <= traffic, "Run origin must precede traffic origin")
    result = {**plan, "status": "ORIGINS_BOUND_NOT_EXECUTED", "origin_state": "LAUNCHER_UTC",
              "run_started_at_utc": stamp(start), "traffic_started_at_utc": stamp(traffic),
              "measurement_started_at_utc": stamp(traffic + timedelta(seconds=plan["phases"]["warmup_seconds"]))}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    plan = sub.add_parser("plan")
    plan.add_argument("--profile", choices=PROFILES, default="H1")
    plan.add_argument("--method-id", choices=METHODS, required=True)
    plan.add_argument("--seed", type=int, required=True)
    plan.add_argument("--schedule-file", required=True)
    plan.add_argument("--schedule-id", required=True)
    plan.add_argument("--execution-mode", choices=("integration", "offline", "dry-run"), required=True)
    plan.add_argument("--data-mode", choices=("live", "calibration", "benchmark", "oracle"), required=True)
    for opt in ("data-base-url", "sdn-base-url", "release-url", "telemetry-url", "run-id"):
        plan.add_argument("--" + opt)
    bind = sub.add_parser("bind-origins")
    bind.add_argument("plan_file", type=Path)
    bind.add_argument("--run-started-at-utc", required=True)
    bind.add_argument("--traffic-started-at-utc", required=True)
    paired = sub.add_parser("pair-check")
    paired.add_argument("h1_plan", type=Path)
    paired.add_argument("h5_plan", type=Path)
    args = parser.parse_args()
    root = Path.cwd()
    if args.command == "pair-check":
        print(json.dumps(compare_pair(root, read_json(args.h1_plan), read_json(args.h5_plan)), indent=2))
        return
    if args.command == "plan":
        kwargs = vars(args).copy()
        del kwargs["command"]
        result = create_plan(root, **kwargs)
    else:
        result = bind_origins(root, read_json(args.plan_file), args.run_started_at_utc, args.traffic_started_at_utc)
        write_new(args.plan_file.parent / "manifest.json", result)
    print(json.dumps({"run_id": result["run_id"], "status": result["status"],
                      "config_hash": result["config_hash"]}, indent=2))


if __name__ == "__main__":
    main()
