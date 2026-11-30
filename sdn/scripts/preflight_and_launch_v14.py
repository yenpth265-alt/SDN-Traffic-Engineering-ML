"""
CF-27 Reproducible SDN v1.4 Integration Preflight & Runner Readiness Gate.

Pure-Python CLI for Runner / QA operators to:
1. Validate fail-closed `data_v1` integration environment variables without ever logging secrets.
2. Validate `TopologyRegistry` (`topology_version`, `topology_hash`, CSV cross-checks, 6 switches, 48 flows).
3. Optionally probe Data API `/health/ready` (`--check-data-health`).
4. Optionally poll SDN Northbound `GET /health` (`--wait-ready`) until:
   - `6/6` OVS switches connected
   - `48/48` flows `VERIFIED`
   - `reconcile_required == False`
   - `data_sync_gate.optimization_tick_eligible == True`

Legacy standalone defaults in `S0AppConfig` are NOT modified.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Optional

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from sdn.apps.ryu_s0_app import S0AppConfig
from sdn.controller.topology_registry import TopologyRegistry


def _http_get_json(
    url: str,
    headers: Mapping[str, str],
    timeout_s: float,
) -> tuple[int, dict[str, Any]]:
    req = urllib.request.Request(url=url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return int(resp.status), json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw.strip() else {"detail": raw}
        except json.JSONDecodeError:
            body = {"detail": raw}
        return int(exc.code), body


def run_preflight(
    env: Optional[Mapping[str, str]] = None,
    *,
    expected_topology_version: Optional[str] = None,
    expected_topology_hash: Optional[str] = None,
    expected_config_version: Optional[str] = None,
    expected_config_hash: Optional[str] = None,
    check_data_health: bool = False,
    http_get_fn: Callable[[str, Mapping[str, str], float], tuple[int, dict[str, Any]]] = _http_get_json,
) -> dict[str, Any]:
    """
    Validate all CF-27 fail-closed requirements for the `data_v1` integration profile.
    Raises `ValueError` on any invalid/missing setting. Never includes secret values in output.
    """
    orig_env: Optional[dict[str, str]] = None
    if env is not None:
        orig_env = dict(os.environ)
        os.environ.clear()
        os.environ.update(env)
    try:
        cfg = S0AppConfig.from_env()
    finally:
        if orig_env is not None:
            os.environ.clear()
            os.environ.update(orig_env)

    errors: list[str] = []
    if not cfg.strict_integration_profile:
        errors.append("SDN_STRICT_INTEGRATION_PROFILE must be set to '1' for Runner integration launch.")
    if not cfg.northbound_enable:
        errors.append("SDN_NORTHBOUND_ENABLE must be set to '1' for Runner integration launch.")
    try:
        cfg.validate_integration_profile()
    except ValueError as exc:
        errors.append(str(exc))

    topo = TopologyRegistry.from_bundle_file(
        cfg.topology_bundle_path,
        csv_config_dir=cfg.csv_config_dir,
        verify_hash=True,
    )
    if expected_topology_version and topo.topology_version != expected_topology_version:
        errors.append(
            f"topology_version mismatch: bundle has {topo.topology_version!r}, expected {expected_topology_version!r}."
        )
    if expected_topology_hash and topo.topology_hash != expected_topology_hash:
        errors.append(
            f"topology_hash mismatch: bundle has {topo.topology_hash!r}, expected {expected_topology_hash!r}."
        )
    env_src = env if env is not None else os.environ
    actual_cfg_ver = str(env_src.get("SDN_CONFIG_VERSION", "1.0")).strip()
    actual_cfg_hash = str(env_src.get("SDN_CONFIG_HASH", "")).strip()
    if expected_config_version and actual_cfg_ver != expected_config_version:
        errors.append(
            f"config_version mismatch: env has {actual_cfg_ver!r}, expected {expected_config_version!r}."
        )
    if expected_config_hash and actual_cfg_hash != expected_config_hash:
        errors.append(
            f"config_hash mismatch: env has {actual_cfg_hash!r}, expected {expected_config_hash!r}."
        )

    data_health: Optional[dict[str, Any]] = None
    if check_data_health and cfg.data_endpoint_url:
        url = f"{cfg.data_endpoint_url.rstrip('/')}/health/ready"
        code, body = http_get_fn(url, {"Accept": "application/json"}, max(1.0, cfg.data_timeout_s))
        data_health = {"http_status": code, "body": body}
        if code != 200:
            errors.append(f"Data API /health/ready failed with HTTP {code}: {body}")

    if errors:
        raise ValueError("SDN CF-27 preflight failed: " + " | ".join(errors))

    return {
        "preflight_ok": True,
        "strict_integration_profile": cfg.strict_integration_profile,
        "data_api_mode": cfg.data_api_mode,
        "demand_provider_mode": cfg.demand_provider_mode,
        "data_endpoint_url": cfg.data_endpoint_url,
        "data_api_key_configured": bool(cfg.data_api_key),
        "northbound_enable": cfg.northbound_enable,
        "northbound_bind": f"{cfg.northbound_host}:{cfg.northbound_port}",
        "northbound_token_configured": bool(cfg.northbound_auth_token),
        "data_outbox_dir": str(cfg.data_outbox_dir),
        "idempotency_db_path": str(cfg.idempotency_db_path),
        "topology_version": topo.topology_version,
        "topology_hash": topo.topology_hash,
        "switch_count": len(topo.get_all_switches()),
        "flow_group_count": len(topo.get_all_flow_groups()),
        "data_health": data_health,
    }


def _extract_nonneg_int_field(
    primary: Mapping[str, Any],
    fallback: Mapping[str, Any],
    canonical_key: str,
    legacy_key: str,
    label: str,
    reasons: list[str],
) -> Optional[int]:
    """
    Resolve an integer readiness counter preferring `canonical_key`, allowing `legacy_key`
    only when `canonical_key` is absent. Fails closed on missing, malformed (non-int/bool/negative),
    or contradictory values between canonical and legacy keys.
    """
    src = primary if (canonical_key in primary or legacy_key in primary) else fallback
    has_canon = canonical_key in src
    has_legacy = legacy_key in src
    if not has_canon and not has_legacy:
        reasons.append(f"{label}_missing")
        return None

    def _parse_val(key: str) -> Optional[int]:
        raw = src[key]
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            reasons.append(f"{label}_malformed({key}={raw!r})")
            return None
        return raw

    canon_val = _parse_val(canonical_key) if has_canon else None
    legacy_val = _parse_val(legacy_key) if has_legacy else None
    if has_canon and has_legacy and canon_val is not None and legacy_val is not None and canon_val != legacy_val:
        reasons.append(f"{label}_contradictory({canonical_key}={canon_val}, {legacy_key}={legacy_val})")
        return None
    return canon_val if has_canon else legacy_val


def evaluate_sdn_readiness_payload(health: Mapping[str, Any]) -> tuple[bool, list[str]]:
    """
    Evaluate SDN `GET /health` JSON against CF-27 Runner readiness gates:
    - 6/6 switches connected (`connected_switch_count`, legacy alias `connected_switches`)
    - 48/48 flows VERIFIED (`verified_flow_count`, legacy alias `verified_flow_groups`)
    - reconcile_required == False (strict boolean, no contradictory readiness flags)
    - data_sync_gate.api_mode == 'data_v1' and optimization_tick_eligible == True
    """
    if not isinstance(health, Mapping):
        return False, ["health_payload_malformed"]

    reasons: list[str] = []
    raw_ready = health.get("sdn_readiness")
    if raw_ready is not None and not isinstance(raw_ready, Mapping):
        return False, ["sdn_readiness_malformed"]
    ready_block: Mapping[str, Any] = raw_ready if isinstance(raw_ready, Mapping) else {}

    switches = _extract_nonneg_int_field(
        ready_block, health, "connected_switch_count", "connected_switches", "switches_connected", reasons
    )
    verified = _extract_nonneg_int_field(
        ready_block, health, "verified_flow_count", "verified_flow_groups", "flows_verified", reasons
    )

    if switches is not None and switches < 6:
        reasons.append(f"switches_connected={switches}/6")
    if verified is not None and verified < 48:
        reasons.append(f"flows_verified={verified}/48")

    # Reconcile flag check (fail closed if missing, non-bool, True, or contradictory)
    rec_in_block = "reconcile_required" in ready_block
    rec_in_top = "reconcile_required" in health
    if not rec_in_block and not rec_in_top:
        reasons.append("reconcile_required_missing")
    else:
        rb_val = ready_block.get("reconcile_required") if rec_in_block else None
        top_val = health.get("reconcile_required") if rec_in_top else None
        if rec_in_block and not isinstance(rb_val, bool):
            reasons.append(f"sdn_readiness.reconcile_required_malformed({rb_val!r})")
        if rec_in_top and not isinstance(top_val, bool):
            reasons.append(f"reconcile_required_malformed({top_val!r})")
        if rec_in_block and rec_in_top and isinstance(rb_val, bool) and isinstance(top_val, bool) and rb_val != top_val:
            reasons.append(f"reconcile_required_contradictory(sdn_readiness={rb_val}, top={top_val})")
        if rb_val is True or top_val is True:
            reasons.append("ovs_reconcile_required=true")

    # Contradictory boolean summary flags inside sdn_readiness must fail closed
    if ready_block:
        if "all_switches_connected" in ready_block and ready_block["all_switches_connected"] is not True:
            reasons.append(f"sdn_readiness.all_switches_connected={ready_block['all_switches_connected']!r}")
        if "all_48_verified" in ready_block and ready_block["all_48_verified"] is not True:
            reasons.append(f"sdn_readiness.all_48_verified={ready_block['all_48_verified']!r}")
        if "ready" in ready_block and ready_block["ready"] is not True:
            reasons.append(f"sdn_readiness.ready={ready_block['ready']!r}")

    gate = health.get("data_sync_gate")
    if not isinstance(gate, Mapping):
        reasons.append("data_sync_gate_missing")
    else:
        if gate.get("api_mode") != "data_v1":
            reasons.append(f"data_sync_gate.api_mode={gate.get('api_mode')!r}")
        if gate.get("routing_conflict_detected") is True:
            reasons.append("data_sync_gate.routing_conflict_detected=true")
        if gate.get("reconcile_required") is True:
            reasons.append("data_sync_gate.reconcile_required=true")
        if gate.get("optimization_tick_eligible") is not True:
            elig_val = gate.get("optimization_tick_eligible")
            elig_str = "false" if elig_val is False else repr(elig_val)
            reasons.append(
                f"optimization_tick_eligible={elig_str} "
                f"(reason={gate.get('optimization_tick_block_reason')!r})"
            )
    return (len(reasons) == 0), reasons


def wait_for_sdn_readiness(
    sdn_base_url: str,
    *,
    auth_token: str,
    timeout_s: float = 30.0,
    poll_interval_s: float = 0.5,
    http_get_fn: Callable[[str, Mapping[str, str], float], tuple[int, dict[str, Any]]] = _http_get_json,
) -> dict[str, Any]:
    """Poll SDN `GET /health` until all CF-27 gates pass or raise `TimeoutError`."""
    if not auth_token or not auth_token.strip():
        raise ValueError("SDN_NORTHBOUND_TOKEN is required to poll SDN /health.")
    deadline = time.monotonic() + max(0.1, float(timeout_s))
    url = f"{sdn_base_url.rstrip('/')}/health"
    headers = {"X-SDN-Token": auth_token, "Accept": "application/json"}
    last_reasons: list[str] = ["no_poll_completed"]
    last_payload: dict[str, Any] = {}

    while True:
        try:
            code, payload = http_get_fn(url, headers, min(2.0, max(0.5, timeout_s)))
            last_payload = payload
            if code == 200:
                ok, reasons = evaluate_sdn_readiness_payload(payload)
                if ok:
                    return {"ready": True, "health": payload}
                last_reasons = reasons
            else:
                last_reasons = [f"http_status={code}"]
        except Exception as exc:
            last_reasons = [f"{type(exc).__name__}: {exc}"]

        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"SDN readiness gate not satisfied within {timeout_s:.1f}s: {', '.join(last_reasons)}"
            )
        time.sleep(max(0.01, float(poll_interval_s)))


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="SDN v1.4 CF-27 Integration Preflight & Readiness Gate")
    parser.add_argument("--expected-topology-version", default=None)
    parser.add_argument("--expected-topology-hash", default=None)
    parser.add_argument("--expected-config-version", default=None)
    parser.add_argument("--expected-config-hash", default=None)
    parser.add_argument("--check-data-health", action="store_true")
    parser.add_argument("--wait-ready", action="store_true")
    parser.add_argument("--sdn-url", default=None, help="Override SDN base URL (default from env bind host/port)")
    parser.add_argument("--wait-timeout-s", type=float, default=30.0)
    parser.add_argument("--poll-interval-s", type=float, default=0.5)
    args = parser.parse_args(argv)

    try:
        report = run_preflight(
            expected_topology_version=args.expected_topology_version,
            expected_topology_hash=args.expected_topology_hash,
            expected_config_version=args.expected_config_version,
            expected_config_hash=args.expected_config_hash,
            check_data_health=args.check_data_health,
        )
        if args.wait_ready:
            sdn_url = args.sdn_url or f"http://{report['northbound_bind']}"
            token = os.environ.get("SDN_NORTHBOUND_TOKEN", "")
            ready = wait_for_sdn_readiness(
                sdn_url,
                auth_token=token,
                timeout_s=args.wait_timeout_s,
                poll_interval_s=args.poll_interval_s,
            )
            report["sdn_readiness"] = ready
    except Exception as exc:
        print(json.dumps({"preflight_ok": False, "error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
