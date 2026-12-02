"""Native Mininet worker: canonical catalog, isolated management veths, process barrier.

Run only via launcher on a dedicated Ubuntu lab. Never call mn -c globally.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.parse

STOP = False


def stop(*_):
    global STOP
    STOP = True


def ip(*args):
    subprocess.run(["ip", *args], check=True, stdout=subprocess.DEVNULL)


def host_ip(host, *args):
    p = host.popen(["ip", *args], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if p.wait(timeout=5):
        raise RuntimeError("Management interface configuration failed")


def build_network(topology):
    from mininet.net import Mininet
    from mininet.node import RemoteController, OVSKernelSwitch
    from mininet.link import TCLink
    net = Mininet(controller=RemoteController, switch=OVSKernelSwitch, link=TCLink)
    try:
        net.addController("c0", controller=RemoteController, ip="127.0.0.1", port=6633)
        nodes = {}
        for sw in topology["switches"]:
            nodes[sw["switch_id"]] = net.addSwitch(sw["switch_id"], protocols="OpenFlow13",
                                                    dpid=f"{sw['dpid']:016x}")
        for h in topology["hosts"]:
            nodes[h["host_id"]] = net.addHost(h["host_id"], ip=h["ip"] + "/24", mac=h["mac"])
        seen = set()
        for link in topology["links"]:
            a, b = link["from_node"], link["to_node"]
            edge = frozenset((a, b))
            if edge in seen:
                continue
            seen.add(edge)
            net.addLink(nodes[a], nodes[b], port1=link["from_port"], port2=link["to_port"],
                        bw=link["capacity_mbps"], delay=f"{link['delay_ms']}ms", max_queue_size=50)
        net.start()
        from network.topology.topology import configure_static_arp
        configure_static_arp(net)
        return net
    except BaseException:
        net.stop()
        raise


def probe_initial_paths(net, topology, deadline):
    hosts = {host.name: host for host in net.hosts}
    addresses = {host["host_id"]: host["ip"] for host in topology["hosts"]}

    def probe(flow):
        source, target = flow["src_host"], flow["dst_host"]
        remaining = deadline - time.time()
        if STOP or remaining <= 0:
            return False
        process = hosts[source].popen(
            ["ping", "-n", "-c", "2", "-i", "0.1", "-W", "1", "-I", f"{source}-eth0", addresses[target]],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            return process.wait(timeout=min(2.0, remaining)) == 0
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            return False

    with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
        flows = topology["flow_groups"]
        return {flow["flow_group_id"]: result for flow, result in zip(flows, pool.map(probe, flows))}


def main():
    import ipaddress
    from integration.orchestration.launch_checks import local_endpoints
    from integration.orchestration.run_manifest import read_yaml, utc, write_new
    from integration.orchestration.network_delivery import prepare_network_delivery
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("manifest", type=Path)
    ap.add_argument("--bridge", required=True)
    args = ap.parse_args()
    manifest = json.loads(args.manifest.read_text())
    profile = read_yaml(manifest["runtime_profile"])
    d = manifest["delivery"]
    delivery = prepare_network_delivery("integration", profile["data_base_url"],
                                        d["release_url"], d["telemetry_url"], os.environ)
    _, _, subnet, _ = local_endpoints(profile)
    subnet = ipaddress.ip_network(subnet)
    raw, state = Path(profile["network_outbox_dir"]), Path(profile["state_dir"])
    topology = json.loads(Path(profile["network_config_dir"], "topology_bundle.json").read_text())
    t0 = utc(manifest["traffic_started_at_utc"]).timestamp()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    net, children, streams, interfaces = None, [], [], []
    root = Path.cwd()

    def start(host, name, script, extra, env):
        stream = (state / f"{name}.log").open("xb")
        streams.append(stream)
        argv = [sys.executable, "-u", str(root / script), "--host", host.name,
                "--manifest", str(args.manifest.resolve()), "--config-dir", profile["network_config_dir"],
                "--outdir", str(raw), *extra]
        p = host.popen(argv, stdout=stream, stderr=subprocess.STDOUT, env=env)
        children.append((name, p))
        return p

    def wait_until(predicate, deadline):
        while True:
            if STOP or time.time() >= deadline or any(p.poll() is not None for _, p in children):
                raise RuntimeError("Mininet worker start barrier failed")
            if predicate():
                return
            time.sleep(.05)

    try:
        net = build_network(topology)
        for i, host in enumerate(sorted(net.hosts, key=lambda h: h.name), 1):
            # Not an OVS port, no default route, no shared fabric counters.
            peer = f"{args.bridge}p{i}"
            ip("link", "add", peer, "type", "veth", "peer", "name", f"{args.bridge}h{i}")
            interfaces.append(peer)
            ip("link", "set", peer, "master", args.bridge)
            ip("link", "set", peer, "up")
            ip("link", "set", f"{args.bridge}h{i}", "netns", str(host.pid))
            host_ip(host, "link", "set", f"{args.bridge}h{i}", "name", "mgmt0")
            host_ip(host, "addr", "add", f"{subnet.network_address + i + 1}/28", "dev", "mgmt0")
            host_ip(host, "link", "set", "mgmt0", "up")
            # Probe exact same Data origin from the host namespace, no secret in argv.
            probe = ("import os,urllib.request,json,sys;"
                     "r=urllib.request.Request(sys.argv[1],headers={'X-API-Key':os.environ['DATA_API_KEY']});"
                     "assert json.load(urllib.request.urlopen(r,timeout=3))['topology_hash']==sys.argv[2]")
            url = profile["data_base_url"].rstrip("/") + "/v1/runs/" + urllib.parse.quote(manifest["run_id"], safe="") + "/topology"
            p = host.popen([sys.executable, "-c", probe, url, topology["topology_hash"]],
                           env=delivery["env"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if p.wait(timeout=5):
                raise RuntimeError(f"Data topology probe failed in {host.name}")
        (state / "mininet.ready").touch(exist_ok=False)
        wait_until(lambda: (state / "start-s0-probes").exists(), t0 - 8)
        probes = probe_initial_paths(net, topology, t0 - 8)
        temporary_report = state / "s0_probes.tmp"
        write_new(temporary_report, {"successful": sum(probes.values()), "flows": probes})
        temporary_report.rename(state / "s0_probes.json")
        if not all(probes.values()):
            raise RuntimeError("S0 forwarding probes did not reach all canonical flow groups")
        wait_until(lambda: (state / "start-producers").exists(), t0 - 2)
        for host in net.hosts:
            start(host, f"receiver-{host.name}", "network/traffic_generator/receiver.py",
                  ["--packet-log"], {k: v for k, v in os.environ.items() if k != "DATA_API_KEY"})
        wait_until(lambda: all("Listening on" in (state / f"receiver-{h.name}.log").read_text(errors="replace")
                               for h in net.hosts), t0 - 2)
        for host in net.hosts:
            start(host, f"sender-{host.name}", "network/traffic_generator/sender.py",
                  ["--schedule", manifest["schedule_file"], "--schedule-id", manifest["schedule_id"],
                   *delivery["sender"]], delivery["env"])
        wait_until(lambda: all("Waiting until" in (state / f"sender-{h.name}.log").read_text(errors="replace")
                               for h in net.hosts), t0 - .5)
        (state / "producers.ready").touch(exist_ok=False)
        while not STOP:
            if any(p.poll() not in (None, 0) for _, p in children):
                raise RuntimeError("Network producer returned nonzero")
            if all(p.poll() == 0 for _, p in children):
                (state / "producers.done").touch(exist_ok=False)
                # Keep OVS up until Runner completes drain/read-back.
                while not STOP:
                    time.sleep(.1)
                return
            if time.time() > t0 + sum(manifest["phases"].values()) + 30:
                raise RuntimeError("Network producers exceeded bounded runtime")
            time.sleep(.1)
    finally:
        for _, p in children:
            if p.poll() is None:
                p.terminate()
        for _, p in children:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=3)
        if net:
            net.stop()
        for peer in interfaces:
            subprocess.run(["ip", "link", "del", peer], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        for f in streams:
            f.close()


if __name__ == "__main__":
    main()
