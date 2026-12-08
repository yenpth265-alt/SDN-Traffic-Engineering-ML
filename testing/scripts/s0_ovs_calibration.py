"""Collect mapping and payload/OVS TX ratios in a disposable Mininet lab."""

import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
import socket
import statistics
import struct
import subprocess
import sys
import time

from integration.orchestration.mininet_worker import build_network
from network.telemetry.counter_parser import parse_dump_ports_output


TOPOLOGY = Path("configs/network/topology_bundle.json")
PAIRS = (("h1", "h5"), ("h5", "h1"), ("h3", "h7"), ("h7", "h3"))
RATES = (2, 4, 6)
REPEATS = 3
MIN_SAMPLES = 2
DURATION_S = 3
PAYLOAD_BYTES = 1000
PACER_TOLERANCE = .05
OFCTL = ("ovs-ofctl", "-O", "OpenFlow13")


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args, node=None, log=None):
    if node is None:
        completed = subprocess.run(args, check=True, capture_output=True, text=True, timeout=15)
        output = completed.stdout
    else:
        with node.popen(list(args), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            try:
                output, error = child.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.communicate()
                raise
            require(child.returncode == 0, f"{node.name}: {args}: {error}")
    if log is not None:
        log.write_text(output, encoding="utf-8")
    return output.strip()


def endpoint_map(net, topology, out):
    switches = {sw["switch_id"]: sw["dpid"] for sw in topology["switches"]}
    actual_dpids = {}
    for bridge in switches:
        command("ovs-vsctl", "del-controller", bridge)
        command(*OFCTL, "show", bridge, log=out / f"{bridge}.show.txt")
        command(*OFCTL, "dump-ports-desc", bridge, log=out / f"{bridge}.ports-desc.txt")
        actual_dpids[bridge] = int(command("ovs-vsctl", "get", "Bridge", bridge, "datapath_id").strip('"'), 16)
    require(actual_dpids == switches, f"DPID mismatch: {actual_dpids} != {switches}")

    endpoints = {}
    for link in topology["links"]:
        node, port = link["from_node"], link["from_port"]
        iface = net[node].intfs[port].name
        raw = json.loads(command("ip", "-j", "-d", "link", "show", "dev", iface, node=net[node],
                                 log=out / f"{iface}.ip-link.json"))[0]
        endpoint = {"interface": iface, "ifindex": raw["ifindex"],
                    "peer_index": raw.get("link_index"), "peer_name": raw.get("link"),
                    "flags": raw["flags"], "kind": raw.get("linkinfo", {}).get("info_kind")}
        if node in switches:
            endpoint["bridge"] = command("ovs-vsctl", "iface-to-br", iface)
            endpoint["ofport"] = int(command("ovs-vsctl", "get", "Interface", iface, "ofport"))
        endpoints[node, port] = endpoint

    checks = []
    physical = set()
    for link in topology["links"]:
        left_key = link["from_node"], link["from_port"]
        right_key = link["to_node"], link["to_port"]
        left, right = endpoints[left_key], endpoints[right_key]
        physical.add(frozenset((left_key, right_key)))
        peer_matches = all(
            (a["peer_name"] == b["interface"] or a["peer_index"] == b["ifindex"])
            and a["kind"] == "veth" and "LOWER_UP" in a["flags"]
            for a, b in ((left, right), (right, left))
        )
        ovs_matches = all(
            key[0] not in switches or (ep["bridge"], ep["ofport"]) == key
            for key, ep in ((left_key, left), (right_key, right))
        )
        checks.append({**link, "from_observed": left, "to_observed": right,
                       "reciprocal_veth_matches": peer_matches, "ovs_ports_match": ovs_matches})
    verified = sum(item["reciprocal_veth_matches"] and item["ovs_ports_match"] for item in checks)
    write_json(out / "mapping.json", {"dpids": actual_dpids, "links": checks,
                                     "verified_directed": verified, "expected_directed": len(checks)})
    require(verified == len(checks) == 32 and len(physical) == 16,
            f"{verified}/32 directed endpoints matched across {len(physical)}/16 physical links")
    print(f"OVS_PEER_MAPPING: {verified}/32 directed links, 16 physical links, 6 DPIDs")
    return endpoints, switches


def isolate_ipv4(net, endpoints, switches, out):
    """Stop kernel IPv6 control frames from contributing to lab port TX counters."""
    interfaces = {(node, ep["interface"]) for (node, _), ep in endpoints.items()}
    interfaces.update((bridge, bridge) for bridge in switches)
    for node, iface in sorted(interfaces):
        knob = f"net.ipv6.conf.{iface}.disable_ipv6"
        command("sysctl", "-qw", f"{knob}=1", node=net[node])
        actual = command("sysctl", "-n", knob, node=net[node], log=out / f"{iface}.ipv6-disabled.txt")
        require(actual == "1", f"IPv6 is still enabled on lab interface {iface}")
    time.sleep(2)  # Drain any control frames already queued before sampling.


def install_path(route, flow, switches, out):
    for bridge in switches:
        command(*OFCTL, "del-flows", bridge)
    for upstream, outgoing in zip(route, route[1:]):
        command(*OFCTL, "add-flow", outgoing["from_node"],
                f'priority=100,udp,in_port={upstream["to_port"]},nw_src={flow["src_ip"]},'
                f'nw_dst={flow["dst_ip"]},tp_dst={flow["udp_port"]},actions=output:{outgoing["from_port"]}')
    for bridge in switches:
        command(*OFCTL, "dump-flows", bridge, log=out / f"{bridge}.flows.txt")


def snapshot(net, route, switches, endpoints, out):
    out.mkdir()
    counters = {}
    for switch in switches:
        data = command(*OFCTL, "dump-ports", switch, log=out / f"{switch}.counters.txt")
        counters.update({(switch, port): stats for port, stats in parse_dump_ports_output(data).items()})
    qdiscs = {}
    for link in route:
        node, port = link["from_node"], link["from_port"]
        iface = endpoints[node, port]["interface"]
        qdiscs[node, port] = json.loads(command(
            "tc", "-s", "-j", "qdisc", "show", "dev", iface, node=net[node],
            log=out / f"{iface}.qdisc.json"))
    return counters, qdiscs


def packets(out_path, ip, port, count, rate=None):
    records = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
        if rate is not None:
            interval = PAYLOAD_BYTES * 8_000 / rate  # Monotonic nanoseconds per UDP payload.
            payload = bytes(PAYLOAD_BYTES - 8)
            start = time.monotonic_ns()
            for seq in range(count):
                wait = (start + seq * interval - time.monotonic_ns()) / 1e9
                if wait > 0:
                    time.sleep(wait)
                sent_at = time.monotonic_ns()
                size = udp.sendto(struct.pack("!Q", seq) + payload, (ip, port))
                records.append((seq, sent_at, size))
        else:
            udp.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
            udp.settimeout(.2)
            udp.bind((ip, port))
            out_path.with_suffix(".ready").touch()
            expires = time.monotonic() + DURATION_S + 4
            seen = set()
            while len(seen) < count and time.monotonic() < expires:
                try:
                    payload, _ = udp.recvfrom(65536)
                except TimeoutError:
                    continue
                seq, = struct.unpack_from("!Q", payload)
                recorded = time.monotonic_ns()
                records.append((seq, recorded, len(payload)))
                seen.add(seq)
    with out_path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("seq", "monotonic_ns", "payload_bytes"))
        writer.writerows(records)


def read_packets(path):
    with path.open(newline="", encoding="utf-8") as stream:
        rows = csv.reader(stream)
        next(rows)
        return [tuple(map(int, row)) for row in rows]


def run_trial(net, route, flow, endpoints, switches, fabric, out, rate):
    out.mkdir()
    count = rate * 1_000_000 * DURATION_S // (8 * PAYLOAD_BYTES)
    receiver_path = out / "received.csv"
    worker = (sys.executable, "-m", "testing.scripts.s0_ovs_calibration", "packets")
    args = (flow["dst_ip"], str(flow["udp_port"]), str(count))
    with (out / "receiver.log").open("w", encoding="utf-8") as log:
        receiver = net[flow["dst_host"]].popen([*worker, str(receiver_path), *args], stdout=log, stderr=log)
        try:
            expiry = time.monotonic() + 3
            while not receiver_path.with_suffix(".ready").exists():
                require(receiver.poll() is None and time.monotonic() < expiry, "UDP receiver did not bind")
                time.sleep(.02)
            before, qos_before = snapshot(net, route, switches, endpoints, out / "before")
            sent_path = out / "sent.csv"
            command(*worker, str(sent_path), *args, "--rate", str(rate), node=net[flow["src_host"]],
                    log=out / "sender.log")
            require(receiver.wait(timeout=8) == 0, "UDP receiver failed")
        finally:
            if receiver.poll() is None:
                receiver.kill()
                receiver.wait(timeout=5)
    time.sleep(.8)
    after, qos_after = snapshot(net, route, switches, endpoints, out / "after")
    sent, received = read_packets(sent_path), read_packets(receiver_path)
    sent_at = {seq: ts for seq, ts, _ in sent}
    sent_bytes = sum(size for _, _, size in sent)
    payload_mbps = (sent[-1][0] * PAYLOAD_BYTES * 8_000) / (sent[-1][1] - sent[0][1])
    received_ids = {seq for seq, _, _ in received}
    delays = sorted((ts - sent_at[seq]) / 1e6 for seq, ts, _ in received if seq in sent_at)
    reasons = []
    if len(sent) != count or received_ids != sent_at.keys() or len(received_ids) != len(received):
        reasons.append("incomplete or duplicate UDP delivery")
    if any(size != PAYLOAD_BYTES for _, _, size in sent + received):
        reasons.append("payload size mismatch")
    if abs(payload_mbps - rate) > PACER_TOLERANCE * rate:
        reasons.append("sender pacing outside 5% of requested rate")

    path_fabric = {link["link_id"] for link in route if link["is_fabric"]}
    results = []
    for link in fabric:
        lid = link["link_id"]
        key = link["from_node"], link["from_port"]
        delta = {name: after[key][name] - before[key][name] for name in before[key]}
        if lid in path_fabric:
            qdisc_drop = sum(x.get("drops", 0) for x in qos_after[key]) - sum(
                x.get("drops", 0) for x in qos_before[key])
            if (delta["tx_packets"] != count or delta["tx_bytes"] <= sent_bytes or
                    delta["tx_drops"] or delta["tx_errors"] or qdisc_drop):
                reasons.append(f"{lid}: inconsistent TX counters or egress drops")
            results.append({"link_id": lid, "counter_delta": delta, "qdisc_drop_delta": qdisc_drop,
                            "k_e": delta["tx_bytes"] / sent_bytes})
        elif delta["tx_packets"] or delta["tx_bytes"]:
            reasons.append(f"{lid}: off-path TX traffic")
    result = {"rate_mbps": rate, "path": [link["link_id"] for link in route], "sent_packets": len(sent),
              "received_packets": len(received), "sent_payload_bytes": sent_bytes, "payload_mbps": payload_mbps,
              "delay_p95_ms": delays[max(0, (len(delays) * 95 + 99) // 100 - 1)] if delays else None,
              "rejection_reasons": reasons, "fabric_samples": results}
    write_json(out / "trial.json", result)
    return result


def run(out, commit):
    out.mkdir(exist_ok=True)
    raw = TOPOLOGY.read_bytes()
    topology = json.loads(raw)
    ranges = {lk["link_id"]: lk for lk in topology["links"]}
    fabric = [lk for lk in topology["links"] if lk["is_fabric"]]
    write_json(out / "protocol.json", {
        "checkout": commit, "start_utc": datetime.now(timezone.utc).isoformat(),
        "topology_hash": topology["topology_hash"], "topology_file_sha256": sha256(raw).hexdigest(),
        "pairs": PAIRS, "path_labels": ["P1", "P2"], "rates_mbps": RATES,
        "packets_payload_bytes": PAYLOAD_BYTES, "duration_s": DURATION_S, "repeats": REPEATS,
        "min_accepted_samples_per_link_and_rate": MIN_SAMPLES, "pacing_tolerance_fraction": PACER_TOLERANCE,
        "counter_source": "OpenFlow 1.3 TX bytes at sending OVS port; qdisc snapshots before/after",
        "traffic_isolation": "IPv4-only measurement; IPv6 disabled on this lab's endpoints and bridge interfaces",
    })
    (out / "topology_bundle.json").write_bytes(raw)
    mapping_dir = out / "mapping"
    mapping_dir.mkdir()
    net = build_network(topology)
    samples = defaultdict(lambda: defaultdict(list))
    trials = []
    try:
        endpoints, switches = endpoint_map(net, topology, mapping_dir)
        isolate_ipv4(net, endpoints, switches, mapping_dir)
        flows = {(f["src_host"], f["dst_host"]): f for f in topology["flow_groups"]}
        paths = {(p["flow_group_id"], p["path_label"]): p for p in topology["candidate_paths"]}
        for pair, label in product(PAIRS, ("P1", "P2")):
            flow = flows[pair]
            path = paths[flow["flow_group_id"], label]
            route = [ranges[link_id] for link_id in path["ordered_link_ids"]]
            route_dir = out / f"{pair[0]}-{pair[1]}-{label}"
            route_dir.mkdir()
            install_path(route, flow, switches, route_dir)
            for rate, repeat in product(RATES, range(1, REPEATS + 1)):
                trial_dir = route_dir / f"{rate}mbps-{repeat}"
                trial = run_trial(net, route, flow, endpoints, switches, fabric, trial_dir, rate)
                trials.append({"trial": trial_dir.relative_to(out).as_posix(), **trial})
                if not trial["rejection_reasons"]:
                    for record in trial["fabric_samples"]:
                        samples[record["link_id"]][rate].append(record["k_e"])
                print(f'{trial_dir.relative_to(out)}: {trial["rejection_reasons"] or "accepted"}')
    finally:
        net.stop()
    links = {}
    for link in fabric:
        lid = link["link_id"]
        by_rate = samples[lid]
        values = [value for group in by_rate.values() for value in group]
        links[lid] = {"accepted_by_rate": {rate: len(by_rate[rate]) for rate in RATES},
                      "k_e_median": statistics.median(values) if values else None,
                      "k_e_min": min(values) if values else None, "k_e_max": max(values) if values else None}
    complete = all(min(link["accepted_by_rate"].values()) >= MIN_SAMPLES for link in links.values())
    summary = {"status": "EVIDENCE_COMPLETE" if complete else "EVIDENCE_INCOMPLETE",
               "mapping_verified_directed": 32, "trials_total": len(trials),
               "trials_accepted": sum(not trial["rejection_reasons"] for trial in trials),
               "fabric_links": links, "trials": trials}
    write_json(out / "summary.json", summary)
    print(f'S0_RESULT {summary["status"]} {summary["trials_accepted"]}/{len(trials)} accepted trials')
    require(complete, "Insufficient valid samples for at least one fabric link and rate")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    probe = modes.add_parser("run")
    probe.add_argument("out", type=Path)
    probe.add_argument("commit")
    packet = modes.add_parser("packets")
    packet.add_argument("out", type=Path)
    packet.add_argument("ip")
    packet.add_argument("port", type=int)
    packet.add_argument("count", type=int)
    packet.add_argument("--rate", type=int)
    args = parser.parse_args()
    if args.mode == "run":
        run(args.out.resolve(), args.commit)
    else:
        packets(args.out, args.ip, args.port, args.count, args.rate)
