"""Fail-closed checks shared by the native Launcher and its offline tests."""
import hashlib
import ipaddress
import json
from urllib.parse import quote, urlsplit

from integration.orchestration.run_manifest import require, utc
from integration.orchestration.preflight import evaluate_sdn_health


def local_endpoints(profile):
    """Single Ubuntu lab; management network is separate from OVS data plane.

    A /28 is sufficient for the root bridge and eight hosts. The caller must
    check that the subnet is unused before creating it.
    """
    data, sdn = map(urlsplit, (profile["data_base_url"], profile["sdn_base_url"]))
    require(data.scheme == sdn.scheme == "http", "Native launch requires local HTTP endpoints")
    ip = ipaddress.IPv4Address(data.hostname)
    subnet = ipaddress.ip_network(f"{ip}/28", strict=False)
    require(subnet.subnet_of(ipaddress.ip_network("10.0.0.0/8")) or
            subnet.subnet_of(ipaddress.ip_network("172.16.0.0/12")) or
            subnet.subnet_of(ipaddress.ip_network("192.168.0.0/16")),
            "Data needs an RFC1918 management address, not host loopback/public IP")
    require(not subnet.overlaps(ipaddress.ip_network("10.0.0.0/24")),
            "Management subnet overlaps experiment data plane")
    require(ip == subnet.network_address + 1, "Data IP must be first usable address of its /28")
    require(sdn.hostname == "127.0.0.1", "SDN northbound must bind local loopback")
    return str(ip), data.port or 80, str(subnet), sdn.port or 80


def ack_count(reply, field, allowed):
    require(isinstance(reply, dict) and type(reply.get(field)) is int and reply[field] in allowed,
            f"Invalid {field} ACK")
    return reply[field]


def topology_hash(bundle):
    core = {key: bundle[key] for key in ("schema_version", "topology_version", "hosts", "switches",
            "links", "flow_groups", "candidate_paths", "initial_paths")}
    return hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def register_run(data, run, topology):
    """Fresh run only; verify identical replay returns zero, then GET context."""
    path = "/v1/runs/" + quote(run["run_id"], safe="")
    reply = data("POST", "/v1/runs", run)
    ack_count(reply, "inserted", {1})
    verify_registered(data, run, topology)
    ack_count(data("POST", "/v1/runs", run), "inserted", {0})
    verify_registered(data, run, topology)
    return {"registration_inserted": 1, "identical_replay_inserted": 0,
            "topology_hash": topology["topology_hash"], "status": "running"}


def verify_registered(data, run, topology):
    path = "/v1/runs/" + quote(run["run_id"], safe="")
    actual = data("GET", path)
    require(actual.get("status") == "running", "Run is not running")
    for key, expected in run.items():
        if key.endswith("_at_utc"):
            require(utc(actual[key]) == utc(expected), "Run origin read-back mismatch")
        else:
            require(actual.get(key) == expected, f"Run read-back mismatch: {key}")
    bundle = data("GET", path + "/topology")
    require(bundle["topology_hash"] == topology_hash(bundle) == topology["topology_hash"] and
            bundle["topology_version"] == topology["topology_version"], "Data topology mismatch")
    return bundle


def s0_rules_ready(health, plan):
    """Allow pre-traffic probes after SDN installs the canonical rules."""
    for key in ("run_id", "topology_hash", "topology_version", "config_version", "config_hash"):
        require(health.get(key) == plan[key], f"SDN bootstrap context mismatch: {key}")
    stage = health.get("readiness_state")
    require(stage != "INSTALL_FAILED", "SDN failed to install the initial rules")
    return stage in {"VERIFICATION_PENDING", "VERIFIED"} and health.get("sdn_readiness", {}).get(
        "connected_switch_count") == 6


def verify_sdn(health, routing, run, topology):
    ok, reasons = evaluate_sdn_health(health)
    require(ok, "SDN readiness: " + "; ".join(reasons))
    for key, value in (("run_id", run["run_id"]), ("topology_hash", topology["topology_hash"]),
                       ("topology_version", topology["topology_version"]),
                       ("config_version", run["config_version"])):
        require(health.get(key) == value, f"SDN health context mismatch: {key}")
        if key != "topology_hash" or key in routing:
            require(routing.get(key) == value, f"Routing state context mismatch: {key}")
    for payload in (health, routing):
        if "config_hash" in payload:
            require(payload["config_hash"] == run["config_hash"], "SDN config_hash mismatch")
    require(routing.get("data_sync_gate", {}).get("optimization_tick_eligible") is True and
            routing.get("in_flight_batch_id") is None and not routing.get("reconcile_required"),
            "Routing sync/reconcile gate is closed")
    require(type(routing.get("state_version")) is int and routing.get("routing_state_complete") is True,
            "Missing or incomplete routing state version")
    routes = routing.get("routing_state")
    if routes is None and isinstance(routing.get("routes"), dict):
        routes = [{"flow_group_id": key, **value} for key, value in routing["routes"].items()]
    require(isinstance(routes, list), "Missing routing rows")
    expected = {r["flow_group_id"]: r["initial_path_id"] for r in topology["initial_paths"]}
    actual = {r["flow_group_id"]: r for r in routes}
    require(len(routes) == len(actual) == 48 and actual.keys() == expected.keys(), "Routing not 48/48")
    for group, initial in expected.items():
        route = actual[group]
        require(route.get("verification_status") == "VERIFIED" and
                route.get("path_id", route.get("current_path_id")) == initial,
                "Initial verified route differs from topology")
    return {"connected_switches": 6, "verified_flows": 48, "state_version": routing["state_version"],
            "sync_gate": True}


def verify_ready_rows(ready, run, topology, cutoff):
    horizon = run["horizon_bins"]
    expected = {(r["flow_group_id"], t) for r in topology["flow_groups"]
                for t in range(cutoff, cutoff + horizon)}
    rows = ready.get("rows", [])
    actual = {(r["flow_group_id"], r["forecast_start"]) for r in rows}
    require(ready.get("status") == "READY" and ready.get("run_id") == run["run_id"] and
            len(expected) == len(rows) == len(actual) and actual == expected,
            "Forecast READY coverage mismatch")
    require(all(r["run_id"] == run["run_id"] and r["forecast_end"] == r["forecast_start"] + 1
                for r in rows), "Forecast row window/run mismatch")
