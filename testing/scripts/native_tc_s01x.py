"""Exercise TC-S01X against real OS-Ken, Mininet and Open vSwitch in an isolated lab."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback

from sdn.controller.state_manager import format_utc_timestamp, parse_utc_timestamp
from sdn.flow_management.switch_driver import ForwardingCheckResult
from sdn.monitoring.snapshot_creator import MockReleasedDemandProvider, SnapshotCreator, SnapshotCreatorConfig
from sdn.schemas.apply_models import ApplyFlowChange, ApplyRequest
from sdn.schemas.snapshot_models import OriginRefs

if __name__ != "__main__":
    from sdn.apps.ryu_s0_app import RyuS0App, _hub
else:
    # Mininet uses the OS Python; the controller runs separately in the OS-Ken venv.
    RyuS0App = object


TOPOLOGY = Path("configs/network/topology_bundle.json")
TARGET = "0x103"
REVERSE = "0x301"
UNRELATED = "0x205"


def require(value, message):
    if not value:
        raise RuntimeError(message)


def json_file(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def ovs_rules(out, phase, topology):
    rows = {flow["flow_group_id"]: [] for flow in topology["flow_groups"]}
    for switch in topology["switches"]:
        sid = switch["switch_id"]
        dump = subprocess.check_output(["ovs-ofctl", "-O", "OpenFlow13", "dump-flows", sid], text=True, timeout=5)
        (out / f"{phase}-{sid}.flows.txt").write_text(dump, encoding="utf-8")
        for line in dump.splitlines():
            cookie = re.search(r"cookie=(0x[0-9a-f]+)", line)
            rule = re.search(r"priority=.* actions=.*", line)
            if cookie and rule and cookie[1] in rows:
                rows[cookie[1]].append((sid, rule[0]))
    return {key: sorted(value) for key, value in rows.items()}


def host_probe(hosts, flow):
    source = flow["src_host"]
    return subprocess.run(["nsenter", "-t", str(hosts[source]), "-n", "ping", "-n", "-c", "2", "-i", ".1",
                           "-W", "1", "-I", f"{source}-eth0", flow["dst_ip"]],
                          capture_output=True, text=True, timeout=4)


class NativeS01XApp(RyuS0App):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        _hub.spawn(self.run_probe)

    def run_probe(self):
        out = Path(os.environ["QA_TC_S01X_DIR"])
        topology = json.loads(TOPOLOGY.read_bytes())
        run_id = os.environ["SDN_RUN_ID"]
        try:
            finish = time.monotonic() + 80
            hosts_path = out / "hosts.json"
            while not hosts_path.is_file():
                require(time.monotonic() < finish, "Mininet namespaces unavailable")
                _hub.sleep(.1)
            hosts = json.loads(hosts_path.read_bytes())
            flows = {row["flow_group_id"]: row for row in topology["flow_groups"]}
            orch = self.orchestrator
            while not orch._bootstrapped:
                require(time.monotonic() < finish, "Controller did not install bootstrap rules")
                _hub.sleep(.1)
            for flow in flows.values():
                require(host_probe(hosts, flow).returncode == 0, f"Initial probe failed: {flow['flow_group_id']}")
            while not orch.state_manager.get_routing_state(run_id).routing_state_complete:
                require(time.monotonic() < finish, "Controller did not verify bootstrap routes")
                _hub.sleep(.2)
            initial = orch.state_manager.get_routing_state(run_id)
            before = ovs_rules(out, "initial-p1", topology)
            require(all(before.values()), "Missing real per-flow rules in bootstrap dump")
            checks = []

            def active_probe(plan, probe_id):
                flow = flows[plan.flow_group_id]
                result = host_probe(hosts, flow)
                phase = f"active-{len(checks)}-{plan.path_id}"
                (out / f"{phase}.ping.txt").write_text(result.stdout + result.stderr, encoding="utf-8")
                rules = ovs_rules(out, phase, topology)
                hop = plan.source_edge_rule
                selected = any(sid == hop.switch_id and re.search(rf"actions=output:{hop.out_port}(?:,|$)", rule)
                               for sid, rule in rules[plan.flow_group_id])
                ok = result.returncode == 0 and selected
                checks.append({"flow_group_id": plan.flow_group_id, "path_id": plan.path_id,
                               "probe_exit": result.returncode, "source_rule_matches": selected, "pass": ok})
                return ForwardingCheckResult(plan.flow_group_id, plan.path_id, plan.path_id if ok else None,
                                             ok, probe_id, error_reason=None if ok else "LIVE_PROBE_FAILED")

            orch.driver._active_probe_callback = active_probe
            now = datetime.now(timezone.utc).replace(microsecond=0)
            start = now + timedelta(seconds=1)
            traffic = start - timedelta(seconds=60)
            origins = OriginRefs(format_utc_timestamp(traffic), format_utc_timestamp(traffic),
                                 format_utc_timestamp(start), 60, 1)
            provider = MockReleasedDemandProvider()
            snapshot = SnapshotCreator(
                topology_registry=orch.topology, state_manager=orch.state_manager, demand_provider=provider,
                config=SnapshotCreatorConfig(config_version=initial.config_version, config_hash=os.environ["SDN_CONFIG_HASH"]),
            )
            snapshot.set_run_origin_refs(run_id, origins)
            provider.populate_uniform_window(run_id=run_id, flow_group_ids=sorted(flows), origin_refs=origins,
                                             start_bin=0, end_bin_exclusive=120, base_mbps=0.0)
            _hub.sleep(32)

            def apply(batch, old, new):
                ts = datetime.now(timezone.utc)
                cutoff = int((ts - start).total_seconds())
                window = snapshot.create_snapshot(run_id=run_id, cutoff=cutoff, lookback_L=30,
                                                  snapshot_as_of_utc=format_utc_timestamp(ts))
                require(window.is_valid and all(item.requested_mbps == 0 for item in window.history),
                        f"Expected valid zero-demand fixture: {window.quality_status}, {window.reason}")
                orch.decision_handler.register_snapshot(window)
                end = parse_utc_timestamp(window.history_cutoff_utc) + timedelta(seconds=3)
                req = ApplyRequest(
                    run_id=run_id, decision_batch_id=batch, snapshot_id=window.snapshot_id,
                    expected_state_version=window.state_version, config_version=window.config_version,
                    forecast_start=window.history_cutoff_utc, forecast_end=format_utc_timestamp(end),
                    apply_deadline_utc=format_utc_timestamp(end),
                    changes=(ApplyFlowChange(TARGET, f"{TARGET}_{old}", f"{TARGET}_{new}"),),
                    topology_version=window.topology_version, topology_hash=orch.topology.topology_hash,
                    config_hash=window.config_hash, snapshot_as_of_utc=window.snapshot_as_of_utc,
                    history_cutoff_utc=window.history_cutoff_utc,
                )
                response = orch.decision_handler.handle_apply_request(req, decision_time_utc=format_utc_timestamp(ts))
                json_file(out / f"{batch}.json", {"request": req.to_dict(), "response": response.to_dict()})
                return response

            def verify_state(phase, label, version):
                snap = orch.state_manager.get_routing_state(run_id)
                routes = {r.flow_group_id: r for r in snap.routing_state}
                prior = {r.flow_group_id: r for r in initial.routing_state}
                require(snap.state_version == version and routes[TARGET].path_id == f"{TARGET}_{label}"
                        and all(routes[f].path_id == prior[f].path_id for f in flows if f != TARGET),
                        f"Routing state changed outside the selected flow in {phase}")
                after = ovs_rules(out, phase, topology)
                require(all(after[f] == before[f] for f in flows if f != TARGET),
                        f"OVS rule changed outside the selected flow in {phase}")
                for direction in (REVERSE, UNRELATED):
                    require(host_probe(hosts, flows[direction]).returncode == 0, f"Unchanged flow {direction} failed")
                json_file(out / f"{phase}-routing.json", snap.to_dict())
                return routes[TARGET]

            forward = apply("p1-to-p2", "P1", "P2")
            require(forward.status.value == "APPLIED" and not forward.deadline_missed,
                    "Native P1→P2 failed verification")
            switched = verify_state("after-p2", "P2", initial.state_version + 1)
            require(switched.last_optimization_change_at is not None, "Verified change timestamp missing")
            blocked = apply("inside-hold-down", "P2", "P1")
            require(blocked.status.value == "REJECTED" and blocked.reason == "HOLDDOWN" and blocked.rule_count == 0
                    and blocked.state_version == forward.state_version, "Hold-down did not reject the reverse apply")
            until = parse_utc_timestamp(switched.last_optimization_change_at) + timedelta(seconds=10.2)
            _hub.sleep(max(0, (until - datetime.now(timezone.utc)).total_seconds()))
            back = apply("p2-to-p1", "P2", "P1")
            require(back.status.value == "APPLIED" and not back.deadline_missed, "Native P2→P1 failed verification")
            verify_state("after-p1", "P1", initial.state_version + 2)
            require([r["path_id"] for r in checks if r["pass"] and r["flow_group_id"] == TARGET]
                    == [f"{TARGET}_P2", f"{TARGET}_P1"], "Expected two successful active-probe transitions")
            json_file(out / "verdict.json", {"verdict": "PASS_LIVE_OVS", "run_id": run_id,
                      "zero_demand_fixture": True, "checks": checks, "untouched_flows": 47,
                      "verified_versions": [initial.state_version, forward.state_version, back.state_version]})
        except Exception:
            (out / "error.txt").write_text(traceback.format_exc(), encoding="utf-8")


def main():
    from integration.orchestration.mininet_worker import build_network

    out = Path(sys.argv[1]).resolve()
    out.mkdir(exist_ok=True)
    env = {**os.environ, "QA_TC_S01X_DIR": str(out), "SDN_RUN_ID": f"tc-s01x-{os.environ['GITHUB_RUN_ID']}",
           "SDN_CONFIG_HASH": "a" * 64, "SDN_CONFIG_VERSION": "v1.0", "SDN_VERIFY_PORT_DESC": "1",
           "SDN_RECONCILE_POLL_INTERVAL_S": ".5", "SDN_NORTHBOUND_ENABLE": "0"}
    topology = json.loads(TOPOLOGY.read_bytes())
    with (out / "controller.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen([".venv-sdn/bin/osken-manager", "--ofp-tcp-listen-port", "6633",
                                    "testing.scripts.native_tc_s01x"], env=env, stdout=log, stderr=log)
        net = None
        try:
            net = build_network(topology)
            temp = out / "hosts.tmp"
            json_file(temp, {host.name: host.pid for host in net.hosts})
            temp.replace(out / "hosts.json")
            finish = time.monotonic() + 175
            while not (out / "verdict.json").is_file():
                if (out / "error.txt").is_file():
                    raise RuntimeError((out / "error.txt").read_text(encoding="utf-8"))
                require(process.poll() is None and time.monotonic() < finish, "Native controller failed or timed out")
                time.sleep(.2)
            print((out / "verdict.json").read_text(encoding="utf-8"), flush=True)
        finally:
            if net is not None:
                net.stop()
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


if __name__ == "__main__":
    main()
