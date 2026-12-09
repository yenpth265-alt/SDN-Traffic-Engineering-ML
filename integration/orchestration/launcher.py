"""Native single-lab Runner launcher; validate/prepare by default, explicit approved execution only."""
import argparse
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
from urllib.parse import quote

from integration.orchestration.launch_checks import (
    ack_count, local_endpoints, register_run, s0_rules_ready, verify_registered, verify_sdn,
)
from integration.orchestration.fault_lane import faultEnv
from integration.orchestration.fault_lane import faultEnv
from integration.orchestration.network_delivery import prepare_network_delivery
from integration.orchestration.preflight import ROLE_KEYS, evaluate_sdn_health
from integration.orchestration.run_manifest import (
    bind_origins, read_json, require, stamp, utc, validate_plan, write_new,
)
from integration.orchestration.readback import read_cursor, verify_control, verify_network, verify_initial_routing


def approved(plan, approval):
    benchmark = plan.get("mode") in {"benchmark", "oracle"}
    gate = "G5_TRIAL_AUTHORIZED" if benchmark else "G2_PILOT_AUTHORIZED"
    require(isinstance(approval, dict) and approval.get("gate") == gate and
            (not benchmark or (approval.get("schedule_id") == plan["schedule_id"] and
                               approval.get("method_id") == plan["method_id"])) and
            approval.get("git_commit") == plan["git_commit"] and approval.get("run_id") == plan["run_id"] and
            approval.get("config_hash") == plan["config_hash"] and
            approval.get("profile") == plan["profile"] and
            isinstance(approval.get("approval_ref"), str) and bool(approval["approval_ref"].strip()),
            "QA execution authorization must match run, checkout, config and H profile")


def required_env(env):
    for key in (*ROLE_KEYS, "SDN_SDN_KEY", "SDN_DATABASE_URL", "SDN_QA_READBACK_DATABASE_URL"):
        require(bool(env.get(key, "").strip()), f"Missing environment variable: {key}")
    for key in (*ROLE_KEYS, "SDN_SDN_KEY"):
        require(not any(c.isspace() for c in env[key]), f"Invalid role key: {key}")
    for alias, key in (("SDN_NETWORK_KEY", "DATA_API_KEY"), ("SDN_DATA_API_KEY", "SDN_SDN_KEY")):
        require(not env.get(alias) or env[alias] == env[key], f"Role key alias mismatch: {alias}")


def child_env(*keys):
    # Do not leak all role/DB credentials to a producer or controller.
    keep = {"PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TZ", "LD_LIBRARY_PATH", "PYTHONPATH",
            "VIRTUAL_ENV", "SSL_CERT_FILE", "SSL_CERT_DIR", *keys}
    return {k: v for k, v in os.environ.items() if k in keep}


def failureDetail(exc, children, env):
    """Describe a failed run with secrets masked; call before children are stopped."""
    text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    for key, value in env.items():
        if value and key.startswith(("SDN_", "DATA_API_KEY")) and key.endswith(("KEY", "TOKEN", "URL")):
            text = text.replace(value, "[redacted]")
    return {"traceback": text[-6000:],
            "childExitCodes": {name: child.poll() for name, child in children.items()}}


@contextmanager
def private_bridge(name, address, subnet):
    routes = json.loads(subprocess.check_output(["ip", "-j", "-4", "route", "show", "table", "all"], text=True))
    network = ipaddress.ip_network(subnet)
    require(not any(ipaddress.ip_network(item["dst"], strict=False).overlaps(network)
                    for item in routes if item.get("dst") not in (None, "default")),
            "Management subnet is already routed; use another isolated lab subnet")
    subprocess.run(["ip", "link", "add", name, "type", "bridge"], check=True)
    try:
        subprocess.run(["ip", "addr", "add", f"{address}/28", "dev", name], check=True)
        subprocess.run(["ip", "link", "set", name, "up"], check=True)
        yield
    finally:
        subprocess.run(["ip", "link", "del", name], check=True)


class Processes:
    def __init__(self, state):
        self.state = Path(state)
        self.children = {}
        self.log_files = []

    def start(self, name, args, env):
        require(name not in self.children, "Duplicate process name")
        stream = (self.state / f"{name}.log").open("xb")
        self.log_files.append(stream)
        p = subprocess.Popen(args, env=env, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        self.children[name] = p
        return p

    def alive(self, *names):
        for name in names:
            if name in self.children:
                require(self.children[name].poll() is None, f"{name} exited unexpectedly")

    def wait(self, name, timeout):
        require(self.children[name].wait(timeout=timeout) == 0, f"{name} failed")

    def stop(self):
        # Reverse dependency order; use process groups for owned processes only.
        for name, p in reversed(list(self.children.items())):
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
                try:
                    p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid, signal.SIGKILL)
                    p.wait(timeout=5)
        for stream in self.log_files:
            stream.close()


def wait_for(predicate, deadline, check=lambda: None):
    while True:
        check()
        require(time.time() < deadline, "Launch readiness deadline exceeded")
        if predicate():
            require(time.time() < deadline, "Launch readiness deadline exceeded")
            return
        time.sleep(.1)


def verify_database(plan):
    """DB must already be migrated and loaded; Launcher never resets or seeds it."""
    with read_cursor() as cur:
        cur.execute("SELECT version FROM public.schema_migrations")
        require({1, 2, 3, 4} <= {row["version"] for row in cur.fetchall()}, "Migrations 001–004 required")
        cur.execute("SELECT topology_hash FROM public.topologies WHERE topology_id=%s", (plan["topology_hash"],))
        row = cur.fetchone()
        require(row and row["topology_hash"] == plan["topology_hash"], "Topology not loaded")
        cur.execute("""SELECT s.topology_id,s.scenario_id,s.seed,s.file_hash,s.seed_family,a.split
                       FROM public.schedules s JOIN public.split_assignments a
                       USING(split_manifest_id,seed_family) WHERE s.schedule_id=%s""", (plan["schedule_id"],))
        row = cur.fetchone()
        require(row and row["topology_id"] == plan["topology_hash"] and row["scenario_id"] == plan["scenario_id"]
                and row["seed"] == plan["seed"] and row["file_hash"] == plan["schedule_sha256"]
                and row["split"] == plan["split"], "Loaded schedule identity/hash differs")
        if plan.get("study") == "d04-v1":
            require(row["seed_family"] == plan["parent_family_id"], "Loaded D-04 family differs")
        cur.execute("SELECT 1 FROM public.runs WHERE run_id=%s", (plan["run_id"],))
        require(cur.fetchone() is None, "Run already exists; use recovery, not fresh launcher")


def prelaunch(args, plan, runtime):
    require(plan["origin_state"] == "UNBOUND" and plan["status"] == "PREPARED_NOT_STARTED",
            "Launcher requires an unbound plan")
    require(plan["execution_mode"] == "integration", "Only explicit integration may launch native services")
    require(args.approval_file, "--execute requires QA approval file")
    approved(plan, read_json(args.approval_file))
    required_env(os.environ)
    require(sys.platform.startswith("linux") and os.geteuid() == 0, "Use dedicated Ubuntu lab with root Mininet privileges")
    require(sys.version_info[:2] == (3, 11), "Runner requires Python 3.11")
    require(20 <= args.startup_lead_s <= 300, "Startup lead must be 20–300 seconds")
    for name in ("ip", "ovs-vsctl", "ovs-ofctl", "mn", "ping",
                 args.data_python, args.sdn_manager, args.network_python):
        require(shutil.which(name) is not None, f"Missing executable: {name}")
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    require(actual == plan["git_commit"], "Checkout differs from manifest")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], check=True)
    # The selected source checkout, rather than the older historical QA pins,
    # is what the matching authorization must attest.
    from integration.orchestration.preflight import dependency_status
    require(all(x["pass"] for x in dependency_status(Path.cwd(), plan["profile"])), "Runner dependency lock mismatch")
    verify_database(plan)
    from sdn.controller.topology_registry import TopologyRegistry
    TopologyRegistry.from_bundle_file(Path(runtime["network_config_dir"], "topology_bundle.json"),
                                      csv_config_dir=runtime["network_config_dir"], verify_hash=True)
    # No global OVS cleanup: abort when existing topology would collide.
    bridges = subprocess.check_output(["ovs-vsctl", "list-br"], text=True).split()
    require(not set(bridges).intersection({"e1", "e2", "e3", "e4", "c1", "c2"}), "Existing lab OVS bridges")
    for port in {6633, local_endpoints(runtime)[3]}:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", port))
    subprocess.run([args.network_python, "-c", "import mininet.net,yaml"], check=True,
                   env=child_env())
    subprocess.run([args.data_python, "-c", "import uvicorn,data.ingestion.online_api"], check=True,
                   env=child_env())


def execute(args, plan, profile, delivery):
    from ml.deployment import verify_deployment
    from integration.orchestration.context import manifest_to_run
    from integration.orchestration.runner import JsonHTTP, build_runner, exclusive_run

    data_ip, data_port, subnet, sdn_port = local_endpoints(profile)
    selected = verify_deployment(profile["ml_deployment_config"])
    require(selected["lookback_L"] == plan["lookback_bins"] and selected["horizon_H"] == plan["horizon_bins"]
            and selected["model_sha256"] == plan["model_sha256"] and
            selected["ml_config_sha256"] == plan["ml_config_hash"], "Selected deployment mismatch")
    prelaunch(args, plan, profile)
    state = Path(profile["state_dir"])
    raw = Path(profile["network_outbox_dir"])
    directory = state.parent
    require(not any(state.iterdir()) and not any(raw.iterdir()) and not (directory / "manifest.json").exists(),
            "Run directory has state or raw logs; do not restart as a new run")
    evidence = {"schema_version": "native_launcher_evidence_v1", "run_id": plan["run_id"],
                "git_commit": plan["git_commit"], "config_hash": plan["config_hash"], "profile": plan["profile"],
                "lookback_L": plan["lookback_bins"], "horizon_H": plan["horizon_bins"],
                "model_sha256": plan["model_sha256"], "pass_system": False, "delivery_verified": False}
    report_path = directory / "launcher_evidence.json"
    if report_path.exists():
        raise ValueError("Launcher evidence already exists")
    decision_log = state / "decision-acks.jsonl"

    topology = read_json(Path(profile["network_config_dir"], "topology_bundle.json"))
    now = datetime.now(timezone.utc)
    manifest = bind_origins(Path.cwd(), plan, stamp(now), stamp(now + timedelta(seconds=args.startup_lead_s)))
    manifest_path = directory / "manifest.json"
    write_new(manifest_path, manifest)
    t0 = utc(manifest["traffic_started_at_utc"]).timestamp()
    finish = t0 + sum(manifest["phases"].values())
    evidence["origins"] = {k: manifest[k] for k in ("run_started_at_utc", "traffic_started_at_utc", "measurement_started_at_utc")}
    run = manifest_to_run(manifest, topology, selected, git_commit=plan["git_commit"], config_version=plan["config_version"])
    runner, runner_state = build_runner(run, profile, topology)
    restart_probe = os.environ.get("PILOT_RESTART_PENDING") == "enabled"
    if restart_probe:
        require(plan["profile"] == "H1" and plan["mode"] == "live" and run["run_id"].startswith("ci-restart-"),
                "Restart probe requires an isolated H1 native pilot")
    if getattr(runner, "runtime_fault", None):
        evidence["runtime_fault"] = runner.runtime_fault
    input_fault = os.environ.get("PILOT_INPUT_FAULT", "")
    if input_fault:
        require(input_fault in {"F01", "F03", "F06"} and plan["profile"] == "H1" and plan["mode"] == "live"
                and run["run_id"].startswith(f"ci-{input_fault.lower()}-"), "Invalid native input fault pilot")
        evidence["input_fault"] = {"fault_id": input_fault, "target_cutoff": 35}
        if input_fault == "F06":
            from testing.scripts.release_fault_probe import install_invalid_outputs
            evidence["input_fault"]["targets"] = install_invalid_outputs(runner.forecast_runner.predictor)
    runner_http = JsonHTTP(profile["data_base_url"], {"X-API-Key": os.environ["SDN_RUNNER_KEY"]}, 3)
    network_http = JsonHTTP(profile["data_base_url"], {"X-API-Key": delivery["env"]["DATA_API_KEY"]}, 3)
    sdn_http = JsonHTTP(profile["sdn_base_url"], {"X-SDN-Token": os.environ["SDN_NORTHBOUND_TOKEN"]}, 2)
    run_path = "/v1/runs/" + quote(run["run_id"], safe="")
    process = Processes(state)
    bridge = "q" + hashlib.sha256(run["run_id"].encode()).hexdigest()[:8]

    def check():
        process.alive("data", "sdn", "mininet")
        p = process.children.get("telemetry")
        if p is not None:
            require(p.poll() is None or (p.poll() == 0 and time.time() >= finish - 1),
                    "Telemetry exited before drain")

    def ready_call(http, path, condition):
        try:
            return condition(http("GET", path))
        except OSError:
            return False

    try:
        runner_lock = nullcontext() if restart_probe else exclusive_run(runner_state / "runner.lock")
        with runner_lock, exclusive_run("/run/lock/sdn-te-native-lab.lock"), private_bridge(bridge, data_ip, subnet):
            try:
                evidence["last_stage"] = "data_api_start"
                data_env = child_env("SDN_DATABASE_URL", "SDN_RUNNER_KEY", "SDN_READER_KEY", "SDN_ML_KEY",
                                     "SDN_OPTIMIZATION_KEY", "SDN_SDN_KEY")
                data_env["SDN_NETWORK_KEY"] = delivery["env"]["DATA_API_KEY"]
                process.start("data", [args.data_python, "-m", "uvicorn", "data.ingestion.online_api:app",
                                       "--host", data_ip, "--port", str(data_port)], data_env)
                wait_for(lambda: ready_call(runner_http, "/health/ready", lambda r: r.get("status") == "ready"),
                         t0 - 10, check)
                # A lost first ACK must not trigger another fresh run. Evidence is retained.
                evidence["last_stage"] = "registration"
                evidence["registration"] = register_run(runner_http, run, topology)
                for key in ("SDN_READER_KEY", "SDN_ML_KEY", "SDN_OPTIMIZATION_KEY", "SDN_SDN_KEY"):
                    role = JsonHTTP(profile["data_base_url"], {"X-API-Key": os.environ[key]}, 3)
                    require(role("GET", run_path + "/topology")["topology_hash"] == plan["topology_hash"],
                            "Role topology read-back mismatch")
                evidence["last_stage"] = "sdn_mininet_start"
                sdn_env = child_env("SDN_NORTHBOUND_TOKEN")
                sdn_env.update(
                    SDN_RUN_ID=run["run_id"], SDN_CONFIG_VERSION=run["config_version"],
                    SDN_CONFIG_HASH=run["config_hash"], SDN_STRICT_INTEGRATION_PROFILE="1",
                    SDN_DATA_API_MODE="data_v1", SDN_DEMAND_PROVIDER_MODE="data_v1",
                    SDN_DATA_ENDPOINT_URL=profile["data_base_url"], SDN_DATA_API_KEY=os.environ["SDN_SDN_KEY"],
                    SDN_DATA_OUTBOX_DIR=str((state / "sdn-outbox").resolve()),
                    SDN_IDEMPOTENCY_DB_PATH=str((state / "sdn-idempotency.sqlite3").resolve()),
                    SDN_NORTHBOUND_ENABLE="1", SDN_NORTHBOUND_HOST="127.0.0.1", SDN_NORTHBOUND_PORT=str(sdn_port),
                    SDN_DATA_TIMEOUT_S="1.0", SDN_NORTHBOUND_SYNC_WAIT_MS="300",
                    SDN_ENABLE_INTRA_EDGE_L3="1", SDN_VERIFY_PORT_DESC="1",
                    SDN_TOPOLOGY_BUNDLE_PATH=str(Path(profile["network_config_dir"], "topology_bundle.json").resolve()),
                    SDN_CSV_CONFIG_DIR=str(Path(profile["network_config_dir"]).resolve()),
                )
                if os.environ.get("PILOT_PROFILE_SDN_GC") == "enabled":
                    sdn_env["SDN_GC_TRACE_FILE"] = str((state / "sdn_gc.csv").resolve())
                if input_fault == "F03":
                    sdn_env["SDN_TEST_ONLY_STALE_CUTOFF"] = str(evidence["input_fault"]["target_cutoff"])
                fault = faultEnv(os.environ)
                if fault:
                    sdn_env.update(fault)
                    evidence["fault_lane"] = json.loads(fault["SDN_TEST_ONLY_FAULT_SPEC"])
                if os.environ.get("PILOT_FREEZE_SDN_GC") == "enabled":
                    sdn_env["SDN_GC_FREEZE"] = "1"
                process.start("sdn", [args.sdn_manager, "--ofp-tcp-listen-port", "6633", "sdn.apps.ryu_s0_app"], sdn_env)
                network_env = child_env()
                network_env["DATA_API_KEY"] = delivery["env"]["DATA_API_KEY"]
                process.start("mininet", [args.network_python, "-m", "integration.orchestration.mininet_worker",
                                          str(manifest_path), "--bridge", bridge], network_env)
                wait_for(lambda: (state / "mininet.ready").exists(), t0 - 8, check)
                evidence["last_stage"] = "s0_forwarding_probe"
                wait_for(lambda: ready_call(sdn_http, "/health", lambda r: s0_rules_ready(r, plan)), t0 - 8, check)
                (state / "start-s0-probes").touch(exist_ok=False)
                s0_report = state / "s0_probes.json"
                wait_for(s0_report.is_file, t0 - 8, check)
                evidence["s0_probes"] = read_json(s0_report)
                wait_for(lambda: ready_call(sdn_http, "/health", lambda r: evaluate_sdn_health(r)[0]), t0 - 8, check)
                routing = runner.optimizer.get_routing_state(run_id=run["run_id"])
                evidence["sdn"] = verify_sdn(sdn_http("GET", "/health"), routing, run, topology)
                evidence["initial_routing_db"] = verify_initial_routing(run, topology, routing["state_version"])
                evidence["last_stage"] = "producer_barrier"
                (state / "start-producers").touch(exist_ok=False)
                wait_for(lambda: (state / "producers.ready").exists(), t0 - 2, check)
                process.start("telemetry", [args.network_python, "-u", "network/telemetry/telemetry_collector.py",
                    "--manifest", str(manifest_path), "--config-dir", profile["network_config_dir"],
                    "--outdir", str(raw), *delivery["collector"]], network_env)
                wait_for(lambda: "Waiting until" in (state / "telemetry.log").read_text(errors="replace"), t0 - .5, check)
                evidence["launch_barrier"] = {"receivers": 8, "senders": 8, "telemetry": 1,
                                              "shared_traffic_origin_utc": manifest["traffic_started_at_utc"],
                                              "ready_at_utc": stamp(datetime.now(timezone.utc))}
                runner.check_processes = check

                def correlate():
                    evidence["last_stage"] = "producer_drain_and_correlate"
                    wait_for(lambda: (state / "producers.done").exists(), finish + 30, check)
                    process.wait("telemetry", 10)
                    process.start("correlate", [args.network_python, "-u", "network/traffic_generator/correlate_traffic.py",
                        "--manifest", str(manifest_path), "--config-dir", profile["network_config_dir"],
                        "--indir", str(raw), "--outdir", str(raw),
                        "--traffic-url", profile["data_base_url"].rstrip("/") + "/v1/network/traffic"], network_env)
                    process.wait("correlate", 120)

                def read_back():
                    evidence["last_stage"] = "network_readback_and_replay"
                    evidence["network"] = verify_network(raw, run, topology, network_http)
                    evidence["delivery_verified"] = True
                    evidence["last_stage"] = "control_readback"
                    runner.decision_journal.export_acks(decision_log)
                    evidence["control"] = verify_control(run, topology, decision_log, sdn_http)

                runner.before_drain = correlate
                runner.after_drain = read_back
                evidence["last_stage"] = "closed_loop"
                if restart_probe:
                    from testing.scripts.native_pending_restart import exercise
                    exercise(runner, runner_state, manifest_path, directory, check, correlate)
                    ack_count(runner_http("PATCH", run_path + "/status", {"status": "failed"}), "updated", {1})
                    require(runner_http("GET", run_path)["status"] == "failed", "Interrupted lab status missing")
                    evidence.update(last_stage="restart_probe_completed", run_status="failed")
                    return {"run_id": run["run_id"], "status": "ok", "scope": "restart_probe_only"}
                result = runner.execute()
                evidence["run_status"] = result["status"]
                require(runner_http("GET", run_path)["status"] == result["status"], "Terminal status read-back failed")
                ack_count(runner_http("PATCH", run_path + "/status", {"status": result["status"]}), "updated", {0})
                evidence["status_replay_updated"] = 0
                if result["status"] == "ok":
                    evidence["last_stage"] = "completed"
                return result
            except BaseException as exc:
                evidence["failure_detail"] = failureDetail(exc, process.children, os.environ)
                # Check ownership: never modify a pre-existing run or conflicting registration.
                try:
                    actual = runner_http("GET", run_path)
                    if runner.finalization_attempted:
                        evidence["status_recovery_required"] = not runner.status["data_status_confirmed"]
                    elif actual.get("manifest") == manifest and actual.get("status") == "running":
                        ack_count(runner_http("PATCH", run_path + "/status", {"status": "failed"}), "updated", {0, 1})
                        evidence["run_status"] = "failed"
                except Exception:
                    evidence["status_recovery_required"] = True
                raise
            finally:
                process.stop()
    except BaseException as exc:
        evidence["failure_type"] = type(exc).__name__
        raise
    finally:
        evidence["runner_state"] = str(runner_state.relative_to(directory))
        if runner.decision_journal is not None and not decision_log.exists():
            try:
                runner.decision_journal.export_acks(decision_log)
            except Exception as exc:
                evidence["decision_export_error_type"] = type(exc).__name__
        write_new(report_path, evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--approval-file", type=Path)
    parser.add_argument("--startup-lead-s", type=int, default=90)
    parser.add_argument("--data-python", default=".venv-data/bin/python")
    parser.add_argument("--sdn-manager", default=".venv-sdn/bin/osken-manager")
    parser.add_argument("--network-python", default="/usr/bin/python3")
    args = parser.parse_args()
    plan = read_json(args.plan)
    profile = validate_plan(Path.cwd(), plan)
    d = plan["delivery"]
    delivery = prepare_network_delivery(plan["execution_mode"], profile["data_base_url"],
                                        d["release_url"], d["telemetry_url"], os.environ)
    if not args.execute:
        print(json.dumps({"run_id": plan["run_id"], "profile": plan["profile"],
                          "execution_mode": plan["execution_mode"], "native_launched": False,
                          "delivery_verified": False, "pass_system": False}))
        return
    # All communication is local to this lab, never through ambient HTTP proxies.
    for name in tuple(os.environ):
        if name.lower() in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
            os.environ.pop(name, None)
    try:
        result = execute(args, plan, profile, delivery)
    except Exception as exc:
        # Logs and evidence are per-run; never print env/DSN/headers.
        print(json.dumps({"run_id": plan["run_id"], "status": "failed", "error_type": type(exc).__name__}),
              file=sys.stderr)
        raise SystemExit(1)
    print(json.dumps(result))
    if result["status"] != "ok":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
