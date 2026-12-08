"""Run one Runner/QA-approved G5 block in a disposable CI lab."""

import argparse
import csv
import errno
from hashlib import sha256
from itertools import groupby
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
from urllib.parse import urlsplit

from integration.orchestration.launcher import approved, required_env, verify_database
from integration.orchestration.readback import read_cursor
from integration.orchestration.run_manifest import create_plan, file_hash, read_json, require, validate_plan, write_new
from testing.scripts.run_benchmarks import build_matrix
from testing.scripts.validate_results import recompute


SCHEDULE_ID = "S1_seed16"
SCHEDULE = Path("experiments/scenarios/demand_plan.csv")
CATALOG_SHA = "d8d915c198caedefc62d94e5a9d543d0a6394e7b24f79b550d33622f7997131a"
SEED16_SHA = "718cc9e67fb469d52ba1ed02abda17e07020ce4b139432ce1210bba7037adc4d"
CALIBRATION = "s0-48121157660"
DEADLINE = .5
ORDER_SEED = 0
REVIEW_PROTOCOL = Path("testing/baselines/2026_11_30/g5_seed16_20_protocol.json")
REVIEW_SHA = "aca72f46de45d6767ff679c69bf92fa7323659c5bc3711b8377fd6c577f1468d"
KEEP = ("PYTHONPATH", "DATA_API_KEY", "SDN_RUNNER_KEY", "SDN_READER_KEY", "SDN_ML_KEY",
        "SDN_OPTIMIZATION_KEY", "SDN_SDN_KEY", "SDN_NORTHBOUND_TOKEN", "SDN_DATABASE_URL",
        "SDN_QA_READBACK_DATABASE_URL")
ROOT = Path.cwd()
OUT = ROOT / "g5-evidence"


def collect_schedule(schedule_id, content_sha):
    require(file_hash(SCHEDULE) == CATALOG_SHA, "Full producer catalog hash differs")
    subset = OUT / f"{schedule_id}.csv"
    with SCHEDULE.open(encoding="utf-8-sig", newline="") as source, subset.open(
        "x", encoding="utf-8", newline=""
    ) as target:
        rows = csv.DictReader(source)
        writer = csv.DictWriter(target, rows.fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(row for row in rows if row["schedule_id"] == schedule_id)
    require(file_hash(subset) == content_sha, f"Selected {schedule_id} bytes differ")


def approved_matrix(block):
    if block is None:
        trial = dict(schedule_id=SCHEDULE_ID, scenario_id="S1", seed=16, split="test",
                     schedule_sha256=SEED16_SHA, schedule_content_sha256=SEED16_SHA)
        return build_matrix([trial], order_seed=ORDER_SEED), None
    require(file_hash(REVIEW_PROTOCOL) == REVIEW_SHA, "Merged Runner/QA matrix bytes differ")
    protocol = read_json(REVIEW_PROTOCOL)
    require(1 <= block <= len(protocol["review_blocks"]) == 30, "Block is outside the approved matrix")
    matrix = build_matrix(protocol["schedules"], order_seed=protocol["order_seed"], faults=protocol["faults"])
    grouped = [(sid, [row["method_id"] for row in rows]) for sid, rows in
               groupby(matrix, key=lambda row: row["schedule_id"])]
    expected = [(item["schedule_id"], item["method_order"]) for item in protocol["review_blocks"]]
    require(grouped == expected and len(matrix) == 150 and not protocol["faults"],
            "Executable ordering differs from the approved review matrix")
    sid = protocol["review_blocks"][block - 1]["schedule_id"]
    return [row for row in matrix if row["schedule_id"] == sid], REVIEW_SHA


def redact(message, env):
    values = [env.get(key, "") for key in KEEP if key != "PYTHONPATH"]
    for key in ("SDN_DATABASE_URL", "SDN_QA_READBACK_DATABASE_URL"):
        values.append(urlsplit(env[key]).password or "")
    for value in sorted(set(values) - {""}, key=len, reverse=True):
        message = message.replace(value, "[redacted]")
    return message


def wait_for_lab_ports(reset_log, sdn_url):
    """Wait out loopback TCP TIME_WAIT before the native launcher's bind check."""
    ports = sorted({6633, urlsplit(sdn_url).port})
    start = time.monotonic()
    blocked = set()
    while True:
        unavailable = []
        for port in ports:
            with socket.socket() as probe:
                try:
                    probe.bind(("127.0.0.1", port))
                except OSError as exc:
                    if exc.errno != errno.EADDRINUSE:
                        raise
                    unavailable.append(port)
        blocked.update(unavailable)
        elapsed = time.monotonic() - start
        if not unavailable or elapsed >= 125:
            write_new(reset_log, {"checked_tcp_ports": ports, "busy_ports_observed": sorted(blocked),
                                  "still_busy": unavailable, "elapsed_s": round(elapsed, 2)})
            require(not unavailable, f"Previous lab ports still busy: {unavailable}")
            if blocked:
                print(f"LAB_RESET ports={sorted(blocked)} released after {elapsed:.1f}s", flush=True)
            return
        time.sleep(1)


def collect_method(run_dir, destination, env):
    for name in ("manifest.plan.json", "manifest.json", "launcher_evidence.json", "runtime.yaml", "qa_approval.json"):
        path = run_dir / name
        if path.is_file():
            shutil.copyfile(path, destination / name)
    raw = destination / "raw"
    raw.mkdir()
    for path in (run_dir / "raw").iterdir():
        if path.is_file() and path.suffix in {".csv", ".jsonl"}:
            shutil.copyfile(path, raw / path.name)
    state = run_dir / "state"
    for pattern in ("s0_probes.json", "decision-acks.jsonl",
                    "*/execution_status.json", "*/optimizer.jsonl"):
        for path in sorted(state.glob(pattern)):
            shutil.copyfile(path, destination / path.name)
    for path in state.glob("*.log"):
        (destination / path.name).write_text(redact(path.read_text(errors="replace"), env), encoding="utf-8")


def benchmark_method(row, topology, env, approved_review_sha):
    method = row["method_id"]
    run_id = f"ci-g5-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}-{method.lower()}"
    destination = OUT / method
    destination.mkdir(exist_ok=False)
    plan = create_plan(
        ROOT, profile="H1", method_id=method, run_id=run_id, schedule_file=SCHEDULE,
        schedule_id=row["schedule_id"], seed=row["seed"], execution_mode="integration",
        data_mode="oracle" if method == "M4" else "benchmark",
        data_base_url=env["DATA_URL"], sdn_base_url=env["SDN_URL"],
        release_url=env["DATA_URL"] + "/v1/network/demand", telemetry_url=env["DATA_URL"] + "/v1/sdn/links",
    )
    require(plan["git_commit"] == env["GITHUB_SHA"] and plan["schedule_sha256"] == CATALOG_SHA
            and plan["calibration_version"] == CALIBRATION and plan["split"] == "test", "G5 plan binding mismatch")
    validate_plan(ROOT, plan)
    verify_database(plan)
    approval = {k: plan[k] for k in ("git_commit", "run_id", "config_hash", "profile", "method_id", "schedule_id")}
    scope = (f"the 30-block M0–M4 matrix merged in PR #57; SHA-256 {approved_review_sha}"
             if approved_review_sha else "one S1_seed16 trial block; M0–M4, one each")
    approval.update(gate="G5_TRIAL_AUTHORIZED", approval_ref=f"Runner/QA approval on 2026-12-09 for {scope}.")
    approved(plan, approval)
    run_dir = ROOT / "experiments/runs" / run_id
    write_new(run_dir / "qa_approval.json", approval)
    command = ["sudo", "--preserve-env=" + ",".join(KEEP), ".venv-runner/bin/python", "-u", "-m",
               "integration.orchestration.launcher", str(run_dir / "manifest.plan.json"), "--execute",
               "--approval-file", str(run_dir / "qa_approval.json"), "--startup-lead-s", "90"]
    wait_for_lab_ports(destination / "lab-reset.json", env["SDN_URL"])
    print(f"START {method} {run_id}", flush=True)
    with (destination / "launcher.log").open("w", encoding="utf-8") as log:
        child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
        for line in child.stdout:
            log.write(redact(line, env))
        exit_code = child.wait()
    subprocess.run(["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(run_dir)], check=True)
    collect_method(run_dir, destination, env)
    with read_cursor() as cur:
        cur.execute("""SELECT detail FROM public.events WHERE run_id=%s AND event_type='CONTROL_TICK'
                       ORDER BY (detail->>'cutoff')::int""", (run_id,))
        ticks = [row["detail"] for row in cur]
    write_new(destination / "control_ticks.json", ticks)
    require(exit_code == 0, f"{method} launcher exit {exit_code}; evidence retained")
    evidence = read_json(destination / "launcher_evidence.json")
    execution = read_json(destination / "execution_status.json")
    control = evidence["control"]
    require(evidence["run_status"] == "ok" and evidence["delivery_verified"]
            and execution["execution_status"] == "FINALIZED", f"{method} terminal/read-back checks failed")
    if method == "M0":
        require(control["decision_batches"] == control["ready_forecasts"] == 0 and
                execution["tick_status_counts"].get("STATIC", 0) > 0, "M0 static baseline contract failed")
    else:
        require(control["status"] in ("VERIFIED", "NOT_OBSERVED"), f"{method} control read-back failed")
        require(any(any(stage["name"] == "OPTIMIZATION" for stage in tick["stages"]) for tick in ticks),
                f"{method} never reached Optimization")
        if method == "M4":
            require(control["ready_forecasts"] == 0 and
                    any(any(stage["name"] == "ORACLE" for stage in tick["stages"]) for tick in ticks),
                    "M4 did not use the isolated oracle")
        else:
            require(control["ready_forecasts"] > 0, f"{method} produced no READY forecast")

    result = recompute(destination, topology, packet_deadline_s=DEADLINE)
    write_new(destination / "validation.json", result)
    require(result["status"] == "VALID", f"{method} raw data did not meet coverage/validity checks")
    print(f'FINISH {method} {result["status"]}', flush=True)
    return {**result, "control": {k: control[k] for k in ("status", "ready_forecasts", "decision_batches")},
            "applied_flows": sum(batch["applied"] for batch in control["apply_results"].values()),
            "schedule_catalog_sha256": plan["schedule_sha256"], "calibration_version": plan["calibration_version"],
            "optimizer_config_hash": plan["optimizer_config_hash"]}


def main(block=None):
    OUT.mkdir(exist_ok=True)
    matrix, approved_review_sha = approved_matrix(block)
    schedule = matrix[0]
    collect_schedule(schedule["schedule_id"], schedule["schedule_content_sha256"])
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT)
    required_env(env)
    topology_file = ROOT / "configs/network/topology_bundle.json"
    topology = read_json(topology_file)
    shutil.copyfile(topology_file, OUT / topology_file.name)
    shutil.copyfile(ROOT / "configs/optimization/optimization.yaml", OUT / "optimization.yaml")
    write_new(OUT / "protocol.json", {"matrix": matrix, "catalog_sha256": CATALOG_SHA,
              "packet_deadline_s": DEADLINE, "calibration_version": CALIBRATION, "checkout": env["GITHUB_SHA"],
              "profile": "H1", "mode": "single_host_sequential_block", "order_seed": matrix[0]["order_seed"],
              "review_block": block, "approved_review_sha256": approved_review_sha})
    results = []
    for row in matrix:
        method = row["method_id"]
        try:
            results.append(benchmark_method(row, topology, env, approved_review_sha))
        except Exception as exc:
            error = redact(str(exc), env)
            results.append({"method_id": method, "status": "FAILED", "error": error})
            print(f"FAIL {method}: {error}", flush=True)
        (OUT / "block-results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    require(all(result["status"] == "VALID" for result in results), "Block completed with incomplete methods")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--block", type=int, help="Block number from the approved full matrix")
    main(parser.parse_args().block)
