"""Read-only Runner preflight; never launches a process or claims system acceptance."""
import argparse
from datetime import datetime, timezone
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

from integration.orchestration.network_delivery import prepare_network_delivery
from integration.orchestration.run_manifest import (
    BASELINE, BASE_DIR, baseline_manifest, file_hash, pinned_profile, read_json,
    validate_plan, safe_path, utc, stamp, write_new,
)

ROLE_KEYS = ("DATA_API_KEY", "SDN_RUNNER_KEY", "SDN_READER_KEY", "SDN_ML_KEY",
             "SDN_OPTIMIZATION_KEY", "SDN_NORTHBOUND_TOKEN")


def evaluate_sdn_health(payload):
    """Evaluate the *actual* v1.4 /health nested fields, not legacy test aliases."""
    ready = payload.get("sdn_readiness")
    gate = payload.get("data_sync_gate")
    reasons = []
    if not isinstance(ready, dict):
        return False, ["sdn_readiness_missing"]
    if ready.get("ready") is not True:
        reasons.append("sdn_readiness_not_ready")
    if type(ready.get("connected_switch_count")) is not int or ready["connected_switch_count"] != 6:
        reasons.append("connected_switch_count_not_6")
    if type(ready.get("verified_flow_count")) is not int or ready["verified_flow_count"] != 48:
        reasons.append("verified_flow_count_not_48")
    if ready.get("reconcile_required") is not False:
        reasons.append("reconciliation_not_clear")
    if ready.get("idempotency_store_durable") is not True or ready.get("demand_ledger_durable") is not True:
        reasons.append("durable_state_not_confirmed")
    if not isinstance(gate, dict) or gate.get("api_mode") != "data_v1" or gate.get("optimization_tick_eligible") is not True:
        reasons.append("data_sync_gate_not_eligible")
    if payload.get("in_flight_batch_id") is not None or payload.get("in_flight_jobs"):
        reasons.append("apply_in_flight")
    return not reasons, reasons


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def http_get(base, path, *, headers=None, timeout=1):
    """GET only; do not forward role secrets on redirects or record response bodies."""
    req = urllib.request.Request(base.rstrip("/") + path, headers=headers or {}, method="GET")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as r:
        if r.status != 200:
            raise ValueError("HTTP response is not 200")
        payload = json.load(r)
    if not isinstance(payload, dict):
        raise ValueError("Expected JSON object")
    return payload


def dependency_status(root, profile):
    from packaging.requirements import Requirement
    lock = "offline-L30-H1" if profile == "H1" else "offline-L30-H5"
    files = [root / "requirements-online.txt", root / f"ml/saved_models/{lock}/requirements-lock.txt"]
    requirements = [line.strip() for f in files for line in f.read_text().splitlines()
                    if line.strip() and not line.lstrip().startswith("#")] + ["pulp==3.3.2"]
    results = []
    for raw in requirements:
        req = Requirement(raw)
        try:
            actual = metadata.version(req.name)
        except metadata.PackageNotFoundError:
            actual = None
        results.append({"requirement": raw, "installed": actual,
                        "pass": actual is not None and req.specifier.contains(actual)})
    return results


def run_preflight(root, manifest=None, *, check_api=False, stage="audit", env=None, get=http_get):
    root = Path(root).resolve()
    env = os.environ if env is None else env
    rows = []
    def add(check, status, expected, actual):
        rows.append({"check": check, "status": status, "expected": expected, "actual": actual})
    def guarded(check, expected, fn):
        try:
            details = fn()
            add(check, "PASS", expected, details)
            return details
        except Exception as exc:
            # Exceptions can contain URLs, headers, payloads or secret env values.
            add(check, "FAIL", expected, type(exc).__name__)
            return None

    b = baseline_manifest(root)
    profiles = [manifest["profile"]] if manifest else ["H1", "H5"]
    add("baseline", "PASS", BASELINE, b["baseline"]["git_commit"])
    def pins():
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True, stderr=subprocess.DEVNULL).strip()
        subprocess.run(["git", "merge-base", "--is-ancestor", BASELINE, head], cwd=root,
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if manifest is not None and manifest["git_commit"] != head:
            raise ValueError("Manifest checkout differs")
        paths = [p["path"] for p in b["source_file_pins"]]
        tree = subprocess.check_output(["git", "ls-tree", "-r", BASELINE], cwd=root, text=True)
        blobs = {line.split("\t", 1)[1]: line.split()[2] for line in tree.splitlines()}
        n = sum(blobs.get(p["path"]) == p["git_blob_sha"] for p in b["source_file_pins"])
        if n != len(paths):
            raise ValueError("Baseline object pin mismatch")
        # Runner's reviewed delta may intentionally modify Runner source/tests; all
        # non-Runner pinned working files must stay unchanged.
        other = [p for p in paths if not p.startswith("integration/orchestration/")]
        changes = subprocess.check_output(["git", "diff", "--name-only", BASELINE, "--", *other],
                                          cwd=root, text=True).splitlines()
        if changes:
            raise ValueError("Non-Runner pinned source differs")
        return {"baseline_pins": n, "checkout": head, "non_runner_pins_unchanged": True}
    guarded("git_source", "baseline ancestor + all 97 Git pins; non-Runner pins unchanged", pins)
    add("runner_python", "PASS" if sys.version_info[:2] == (3, 11) else "FAIL",
        "Python 3.11", platform.python_version())
    native = {x: shutil.which(x) is not None for x in ("mn", "ovs-vsctl", "ovs-ofctl")}
    add("native_network_tools", "PASS" if sys.platform.startswith("linux") and all(native.values()) else "FAIL",
        "Linux target with Mininet/OVS", {"platform": sys.platform, **native})
    for profile in profiles:
        prefix = profile.lower()
        cfg = guarded(prefix + "_profile", "pinned H/L/delta/model/config/topology and development policy",
                      lambda p=profile: pinned_profile(root, p))
        # Store concise, non-secret evidence instead of the full parsed configs.
        if cfg is not None:
            c, runtime, selected, topology, network = cfg
            rows[-1]["actual"] = {
                "H": selected["horizon_H"], "L": selected["lookback_L"], "delta_s": selected["delta_s"],
                "model_sha256_declared": selected["model_sha256"],
                "ml_config_hash_declared": selected["ml_config_sha256"],
                "topology_hash_recomputed": topology["topology_hash"],
                "network_config_hash_declared": network["network_config_hash"],
                "ovs_port_mapping_verified_in_bundle": topology["ovs_port_mapping_verified"],
                "forecast_rows": 48 * selected["horizon_H"],
            }
            def verify_catalogs():
                from sdn.controller.topology_registry import TopologyRegistry
                base = root / runtime["network_config_dir"]
                topo = TopologyRegistry.from_bundle_file(base / "topology_bundle.json",
                                                        csv_config_dir=base, verify_hash=True)
                return {"hash": topo.topology_hash, "csv_crosscheck": True}
            guarded(prefix + "_topology_catalogs", "recompute hash and compare CSV catalogs", verify_catalogs)
            artifact = (root / runtime["ml_deployment_config"]).parent / selected["artifact_dir"]
            def verify_ml_config():
                actual = file_hash(artifact / "ml_config.json")
                if actual != selected["ml_config_sha256"]:
                    raise ValueError("ML config SHA mismatch")
                return {"ml_config_hash_verified": actual}
            guarded(prefix + "_ml_config_bytes", "actual ML config SHA256", verify_ml_config)
            def verify_model():
                from ml.deployment import verify_deployment
                from optimization.config_loader import load_optimization_config
                # Existing loader resolves profile paths from repository cwd.
                if Path.cwd().resolve() != root:
                    raise ValueError("Run from repo root")
                dep = verify_deployment(root / runtime["ml_deployment_config"])
                opt = load_optimization_config(root / runtime["optimization_config"])
                if manifest is not None and opt["optimizer_config_hash"] != manifest["optimizer_config_hash"]:
                    raise ValueError("Optimizer hash differs from run manifest")
                return {"model_sha256_verified": dep["model_sha256"],
                        "ml_config_hash_verified": dep["ml_config_sha256"],
                        "optimizer_config_hash": opt["optimizer_config_hash"]}
            guarded(prefix + "_model_and_optimizer_bytes", "actual model/config bytes + optimizer config hash", verify_model)
        deps = guarded(prefix + "_dependency_lock", "actual installed versions satisfy profile requirements",
                       lambda p=profile: dependency_status(root, p))
        if deps is not None and not all(x["pass"] for x in deps):
            rows[-1]["status"] = "FAIL"

    runtime = None
    if manifest is None:
        add("run_manifest", "NOT_RUN", "actual plan with verified schedule file, seed, run ID and hashes",
            "No run plan supplied; no real manifest generated")
        add("role_env", "NOT_RUN", "role secrets from target environment", "No target run")
    else:
        runtime = guarded("run_manifest", "validate plan/config/schedule hashes", lambda: validate_plan(root, manifest))
        if runtime is not None:
            rows[-1]["actual"] = {"run_id": manifest["run_id"], "config_hash": manifest["config_hash"],
                                  "schedule_sha256": manifest["schedule_sha256"], "profile": manifest["profile"]}
            def gate():
                d = manifest["delivery"]
                prepare_network_delivery(manifest["execution_mode"], runtime["data_base_url"],
                                         d["release_url"], d["telemetry_url"], env)
                return {"mode": manifest["execution_mode"], "delivery_verified": False}
            guarded("network_delivery_config", "explicit mode, exact endpoint paths, same origin, key env", gate)
        if manifest["execution_mode"] == "integration":
            missing = [key for key in ROLE_KEYS if not isinstance(env.get(key), str)
                       or not env[key].strip() or any(c.isspace() for c in env[key])]
            add("role_env", "FAIL" if missing else "PASS", "all role env names set (values never logged)",
                {"missing_or_invalid_names": missing})
        else:
            add("role_env", "NOT_APPLICABLE", "no HTTP in offline/dry-run", "not used")
        if stage == "postregistration":
            def origins():
                from datetime import timedelta
                start, traffic, measured = map(utc, (manifest["run_started_at_utc"],
                    manifest["traffic_started_at_utc"], manifest["measurement_started_at_utc"]))
                if manifest["origin_state"] != "LAUNCHER_UTC" or not start <= traffic or measured != traffic + timedelta(seconds=60):
                    raise ValueError("Invalid origins")
                return {"origin_state": "LAUNCHER_UTC", "warmup_s": 60}
            guarded("origins", "actual launcher origins; measurement=traffic+60s", origins)
        else:
            add("origins", "NOT_RUN", "bind actual launcher UTC before registering run", manifest["origin_state"])
    if check_api and (manifest is None or runtime is None or manifest["execution_mode"] != "integration"):
        add("api_readiness", "FAIL", "explicit integration manifest and valid configuration", "not applicable")
    elif check_api:
        timeout = max(.2, float(runtime["http_timeout_s"]))
        def ready():
            payload = get(runtime["data_base_url"], "/health/ready", timeout=timeout)
            if payload.get("status") != "ready":
                raise ValueError("Data not ready")
            return {"status": "ready"}
        guarded("data_health", "GET /health/ready -> ready; migrations 1–4", ready)
        if stage == "postregistration":
            run_path = "/v1/runs/" + urllib.parse.quote(manifest["run_id"], safe="")
            def check_run():
                body = get(runtime["data_base_url"], run_path,
                           headers={"X-API-Key": env["SDN_RUNNER_KEY"]}, timeout=timeout)
                for key, expected in (("run_id", manifest["run_id"]), ("config_hash", manifest["config_hash"]),
                                      ("topology_id", manifest["topology_hash"]), ("status", "running"),
                                      ("lookback_bins", manifest["lookback_bins"]), ("horizon_bins", manifest["horizon_bins"]),
                                      ("ml_config_hash", manifest["ml_config_hash"]), ("method_id", manifest["method_id"])):
                    if body.get(key) != expected:
                        raise ValueError("Registered context differs")
                for key in ("run_started_at_utc", "traffic_started_at_utc", "measurement_started_at_utc"):
                    if utc(body[key]) != utc(manifest[key]):
                        raise ValueError("Registered origins differ")
                return {"run_id": manifest["run_id"], "registration": "matched"}
            guarded("data_run_readback", "registered run ID/hash/topology/H/L/origins/status match", check_run)
            def read_topology():
                for key in ("SDN_RUNNER_KEY", "DATA_API_KEY", "SDN_READER_KEY", "SDN_ML_KEY", "SDN_OPTIMIZATION_KEY"):
                    body = get(runtime["data_base_url"], run_path + "/topology",
                               headers={"X-API-Key": env[key]}, timeout=timeout)
                    from sdn.controller.topology_registry import TopologyRegistry
                    catalog = TopologyRegistry.from_bundle_dict(body, verify_hash=True)
                    if catalog.topology_hash != manifest["topology_hash"]:
                        raise ValueError("Data topology differs")
                return {"hash": manifest["topology_hash"], "authorized_topology_reads": 5}
            guarded("data_topology_readback", "role-authorized GET topology; hash matches", read_topology)
            def sdn_ready():
                body = get(runtime["sdn_base_url"], "/health", headers={"X-SDN-Token": env["SDN_NORTHBOUND_TOKEN"]},
                           timeout=timeout)
                ok, reasons = evaluate_sdn_health(body)
                if not ok:
                    raise ValueError("SDN readiness false")
                for key in ("run_id", "config_version", "topology_version", "topology_hash"):
                    if body.get(key) != manifest[key]:
                        raise ValueError("SDN readiness context mismatch")
                if "config_hash" in body and body["config_hash"] != manifest["config_hash"]:
                    raise ValueError("SDN config hash mismatch")
                return {"switches": 6, "verified_flows": 48, "sync_eligible": True,
                        "config_hash_observable_in_health": "config_hash" in body}
            guarded("sdn_health", "actual nested fields, durable state, sync gate and context", sdn_ready)
        else:
            add("sdn_health", "NOT_RUN", "postregistration after SDN/OVS bootstrap", "prelaunch stage")
    else:
        add("api_readiness", "NOT_RUN", "explicit live GET checks in target environment", "no HTTP requests")
    add("sdn_live_config_hash", "NOT_RUN", "verify actual SDN launch env + bound snapshot config_hash", "launcher/snapshot evidence pending")
    add("network_ack_sql", "NOT_RUN", "actual producer ACK, outbox drain and SQL read-back", "requires authorized pilot")
    add("native_launcher", "NOT_RUN", "native lifecycle uses delivery gate before child processes",
        "launcher.py implemented; native Ubuntu execution evidence still required")
    add("gate_authorization", "BLOCKED", "formal G1 sign-off and explicit QA authorization for live pilot",
        b["baseline"]["gate_status"])
    return {"schema_version": "runner_preflight_v1", "checked_at_utc": stamp(datetime.now(timezone.utc)),
            "stage": stage, "run_id": manifest["run_id"] if manifest else None,
            "baseline_commit": BASELINE, "checks": rows, "launch_permitted": False,
            "delivery_verified": False, "pass_system": False,
            "conclusion": "BLOCKED_FOR_INTEGRATION; PREPARATION_ONLY"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--stage", choices=("audit", "prelaunch", "postregistration"), default="audit")
    parser.add_argument("--check-api", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.check_api and args.stage == "audit":
        parser.error("--check-api requires an explicit prelaunch/postregistration stage")
    report = run_preflight(Path.cwd(), read_json(args.manifest) if args.manifest else None,
                           check_api=args.check_api, stage=args.stage)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    write_new(args.output, report)
    print(json.dumps({"conclusion": report["conclusion"], "report": str(args.output)}, indent=2))
    # Fail closed: this baseline authorizes preparation, not launch.
    raise SystemExit(2)


if __name__ == "__main__":
    main()
