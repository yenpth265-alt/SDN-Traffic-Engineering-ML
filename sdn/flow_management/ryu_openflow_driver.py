"""
Ryu / OS-Ken OpenFlow 1.3 Switch Driver (`SwitchDriverProtocol` implementation).

Isolated from the pure-Python SDN core (`TopologyRegistry`, `RouteCompiler`,
`StateManager`, `RuleInstaller`, `RuleVerifier`, `DecisionHandler`, `SnapshotCreator`).
Supports both `ryu` and `os_ken` runtimes via lazy imports, while remaining
testable on Windows using fake datapath/event/reply objects (`PASS_MOCK_ADAPTER`).

Never fabricates `LIVE_OVS` verification evidence: `verify_forwarding_counter_or_probe`
requires real OpenFlow `FlowStats` rule presence AND real counter delta or active
probe confirmation before returning `counter_or_probe_ok=True`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from json import dumps as _json_dumps
import logging as _logging
import threading
import time
from typing import Any, Callable, Mapping, Optional, Sequence

from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.flow_matcher import FlowMatchPolicy, FlowMatchSpec
from sdn.flow_management.route_compiler import CompiledPathPlan, OpenFlowRuleSpec
from sdn.flow_management.switch_driver import (
    BarrierReceipt,
    FlowModCommand,
    FlowModReceipt,
    ForwardingCheckResult,
    SwitchDriverError,
    SwitchDriverProtocol,
    SwitchFlowStatsEntry,
    SwitchOperationLogEntry,
    SwitchPhaseTag,
    SwitchPortDescEntry,
    SwitchTimeoutError,
)
from sdn.schemas.state_models import EvidenceMode


@dataclass(frozen=True)
class RyuDriverConfig:
    """Configuration for `RyuOpenFlowDriver` OpenFlow 1.3 wire behavior."""

    barrier_timeout_s: float = 2.0
    flow_stats_timeout_s: float = 2.0
    min_counter_packet_delta: int = 1
    strict_dpid_validation: bool = True
    hard_timeout_s: int = 0
    idle_timeout_s: int = 0
    # Bounded polling for live OVS forwarding counter verification (`Phase 10.1`):
    # Default 0.0 keeps mock adapter unit tests instant; live Ubuntu sets e.g. 1.0s / 0.1s.
    counter_verify_timeout_s: float = 0.0
    counter_verify_poll_interval_s: float = 0.1


@dataclass
class _PendingBarrier:
    dpid: int
    xid: int
    phase: SwitchPhaseTag
    event: Any
    conn_epoch: int = 0
    datapath_id: int = 0
    confirmed: bool = False
    error_reason: Optional[str] = None


@dataclass
class _PendingFlowStats:
    dpid: int
    xid: int
    event: Any
    conn_epoch: int = 0
    datapath_id: int = 0
    raw_stats: list[Any] = field(default_factory=list)
    error_reason: Optional[str] = None


@dataclass
class _PendingPortDesc:
    dpid: int
    xid: int
    event: Any
    conn_epoch: int = 0
    datapath_id: int = 0
    raw_ports: list[Any] = field(default_factory=list)
    error_reason: Optional[str] = None


def _default_sleep(seconds: float) -> None:
    """
    Eventlet-safe sleep that yields cooperatively when running inside OS-Ken / Ryu
    (never blocking the OpenFlow receive loop) and falls back to `time.sleep` otherwise.
    """
    if seconds <= 0.0:
        return
    try:
        import eventlet  # type: ignore
        import eventlet.patcher  # type: ignore

        if eventlet.patcher.is_monkey_patched("thread") or eventlet.patcher.is_monkey_patched("time"):
            eventlet.sleep(seconds)
            return
    except ImportError:
        pass
    time.sleep(seconds)


def _default_event_factory() -> Any:
    """
    Create a synchronization event compatible with eventlet (if monkey-patched)
    or standard Python `threading.Event`.
    """
    try:
        import eventlet.event  # type: ignore
        import eventlet.patcher  # type: ignore

        if eventlet.patcher.is_monkey_patched("thread"):
            return _EventletEventAdapter(eventlet.event.Event())
    except ImportError:
        pass
    return threading.Event()


class _EventletEventAdapter:
    """Adapts `eventlet.event.Event` to the `.set()` / `.wait(timeout=...)` API."""

    def __init__(self, ev: Any) -> None:
        self._ev = ev

    def set(self) -> None:
        if not self._ev.ready():
            self._ev.send(True)

    def wait(self, timeout: Optional[float] = None) -> bool:
        if timeout is None:
            self._ev.wait()
            return True
        try:
            import eventlet.timeout  # type: ignore

            with eventlet.timeout.Timeout(timeout, False):
                self._ev.wait()
            return bool(self._ev.ready())
        except ImportError:
            self._ev.wait()
            return bool(self._ev.ready())


def _extract_ofp_out_port(stat: Any, ofproto: Any) -> Optional[int]:
    """Extract the first `OFPActionOutput.port` from an OF1.3 `OFPFlowStats` entry."""
    instructions = getattr(stat, "instructions", None) or ()
    apply_type = getattr(ofproto, "OFPIT_APPLY_ACTIONS", 4)
    for inst in instructions:
        inst_type = getattr(inst, "type", None)
        if inst_type is not None and inst_type != apply_type:
            continue
        for action in getattr(inst, "actions", None) or ():
            port = getattr(action, "port", None)
            if port is not None:
                return int(port)
    # Fallback for simplified mock stats objects exposing out_port directly
    direct = getattr(stat, "out_port", None)
    return int(direct) if direct is not None else None


def _ofp_match_to_flow_match_spec(
    raw_match: Any,
    *,
    flow_group_id: str,
    cookie_int: int,
) -> Optional[FlowMatchSpec]:
    """Convert a Ryu `OFPMatch`, dict, or `FlowMatchSpec` into `FlowMatchSpec`."""
    if isinstance(raw_match, FlowMatchSpec):
        return raw_match
    if raw_match is None:
        return None
    # Ryu OFPMatch supports `in` / `__getitem__` / `get` or `.to_jsondict()`
    get_fn = getattr(raw_match, "get", None)
    if not callable(get_fn):
        return None
    in_port = get_fn("in_port")
    eth_type = get_fn("eth_type")
    ipv4_src = get_fn("ipv4_src")
    ipv4_dst = get_fn("ipv4_dst")
    if in_port is None or eth_type is None or ipv4_src is None or ipv4_dst is None:
        return None
    ip_proto = get_fn("ip_proto")
    udp_dst = get_fn("udp_dst")
    policy = (
        FlowMatchPolicy.L4_UDP_DPORT
        if udp_dst is not None
        else FlowMatchPolicy.L3_IPV4_PAIR
    )
    return FlowMatchSpec(
        flow_group_id=flow_group_id,
        flow_cookie_hex=f"0x{cookie_int:X}",
        flow_cookie_int=cookie_int,
        in_port=int(in_port),
        eth_type=int(eth_type),
        ipv4_src=str(ipv4_src),
        ipv4_dst=str(ipv4_dst),
        match_policy=policy,
        ip_proto=int(ip_proto) if ip_proto is not None else None,
        udp_dst=int(udp_dst) if udp_dst is not None else None,
    )


class RyuOpenFlowDriver(SwitchDriverProtocol):
    """
    Live OpenFlow 1.3 driver implementing `SwitchDriverProtocol` for Ryu / OS-Ken.

    Thread/eventlet-safe design:
    - Ryu event handlers (`handle_barrier_reply`, `handle_flow_stats_reply`,
      `handle_error_msg`) never block; they update pending waiters and signal
      events immediately so the OpenFlow receive loop remains responsive.
    - All 6 canonical switches (`DPID 1..6`) are tracked in `_datapaths`.
    """

    def __init__(
        self,
        topology_registry: TopologyRegistry,
        config: Optional[RyuDriverConfig] = None,
        *,
        event_factory: Optional[Callable[[], Any]] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
        active_probe_callback: Optional[
            Callable[[CompiledPathPlan, Optional[str]], ForwardingCheckResult]
        ] = None,
    ) -> None:
        self._topology = topology_registry
        self._config = config or RyuDriverConfig()
        self._event_factory = event_factory or _default_event_factory
        self._sleep_fn = sleep_fn or _default_sleep
        self._active_probe_callback = active_probe_callback

        self._lock = threading.RLock()
        self._datapaths: dict[int, Any] = {}
        self._expected_dpids: frozenset[int] = frozenset(
            sw.dpid for sw in self._topology.get_all_switches()
        )
        self._xid_counter: int = 0
        self._seq_counter: int = 0
        self._op_log: list[SwitchOperationLogEntry] = []

        self._pending_barriers: dict[tuple[int, int], _PendingBarrier] = {}
        self._pending_flow_stats: dict[tuple[int, int], _PendingFlowStats] = {}
        self._pending_port_desc: dict[tuple[int, int], _PendingPortDesc] = {}
        self._recent_flowmod_errors: dict[tuple[int, int, int], str] = {}
        self._flowmod_xids_by_dpid: dict[int, list[tuple[int, int]]] = {}
        self._baseline_packet_counts: dict[tuple[int, str, str], int] = {}
        self._connection_epochs: dict[int, int] = {}
        self._datapath_identities: dict[int, int] = {}
        self._rule_generations: dict[tuple[int, int, int, tuple[tuple[str, Any], ...]], int] = {}
        self._tracked_rules: dict[tuple[int, int, int, tuple[tuple[str, Any], ...]], str] = {}
        self._disconnect_events: list[tuple[int, str]] = []
        self._ignored_stale_events: list[tuple[int, str]] = []
        self._verification_budget_deadline_monotonic: Optional[float] = None
        # Isolated test-only live fault hook (F09-F12): strictly disabled by default;
        # requires BOTH SDN_TEST_ONLY_FAULT_ENABLE=1 AND valid JSON in SDN_TEST_ONLY_FAULT_SPEC.
        self._test_only_fault_spec: Optional[dict[str, Any]] = None
        self._test_only_fault_log: list[dict[str, Any]] = []
        self._init_test_only_fault_spec()

    def _init_test_only_fault_spec(self) -> None:
        import json as _json
        import os as _os

        if _os.environ.get("SDN_TEST_ONLY_FAULT_ENABLE", "").strip() != "1":
            return
        raw = _os.environ.get("SDN_TEST_ONLY_FAULT_SPEC", "").strip()
        if not raw:
            return
        try:
            spec = _json.loads(raw)
        except Exception:
            return
        if not isinstance(spec, dict) or spec.get("fault_id") not in ("F09", "F10", "F11", "F12"):
            return
        spec = dict(spec)
        spec.setdefault("remaining_triggers", 1)
        spec.setdefault("drop_flow_stats_remaining", 0)
        spec.setdefault("target_phase", SwitchPhaseTag.PRIMARY_SOURCE_EDGE.value)
        self._test_only_fault_spec = spec

    def get_test_only_fault_log(self) -> tuple[dict[str, Any], ...]:
        with self._lock:
            return tuple(dict(x) for x in self._test_only_fault_log)

    def _consume_test_only_fault(
        self,
        op: str,
        *,
        dpid: int,
        phase: SwitchPhaseTag,
        flow_group_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        from datetime import datetime, timezone

        with self._lock:
            spec = self._test_only_fault_spec
            if spec is None:
                return None
            fid = str(spec["fault_id"])
            t_dpid = spec.get("target_dpid")
            if t_dpid is not None and int(t_dpid) != int(dpid):
                return None
            t_fg = spec.get("target_flow_group_id")
            if t_fg is not None and flow_group_id is not None and str(t_fg) != str(flow_group_id):
                return None
            if op == "FLOW_STATS":
                if fid != "F09" or int(spec.get("drop_flow_stats_remaining", 0)) <= 0:
                    return None
                if int(spec.get("remaining_triggers", 0)) > 0:
                    return None  # Only drop FlowStats AFTER F09 barrier fault fired
                spec["drop_flow_stats_remaining"] = int(spec["drop_flow_stats_remaining"]) - 1
                entry = {
                    "fault_id": fid,
                    "fault_seed": spec.get("fault_seed"),
                    "op": op,
                    "dpid": int(dpid),
                    "flow_group_id": flow_group_id,
                    "phase": phase.value,
                    "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                }
                self._test_only_fault_log.append(entry)
                _logging.getLogger(__name__).warning("TEST_ONLY_FAULT_FIRED %s", _json_dumps(entry, sort_keys=True))
                return dict(spec)

            if int(spec.get("remaining_triggers", 0)) <= 0:
                return None
            if phase.value != str(spec.get("target_phase", SwitchPhaseTag.PRIMARY_SOURCE_EDGE.value)):
                return None
            if op == "BARRIER" and fid != "F09":
                return None
            if op == "FLOW_MOD" and fid not in ("F10", "F11", "F12"):
                return None
            if op == "FLOW_MOD" and t_fg is not None and str(t_fg) != str(flow_group_id):
                return None
            spec["remaining_triggers"] = int(spec["remaining_triggers"]) - 1
            entry = {
                "fault_id": fid,
                "fault_seed": spec.get("fault_seed"),
                "op": op,
                "dpid": int(dpid),
                "flow_group_id": flow_group_id,
                "phase": phase.value,
                "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            }
            self._test_only_fault_log.append(entry)
            _logging.getLogger(__name__).warning("TEST_ONLY_FAULT_FIRED %s", _json_dumps(entry, sort_keys=True))
            return dict(spec)

    def set_verification_budget_deadline(
        self, budget_seconds: Optional[float]
    ) -> None:
        """
        Constrain bounded forwarding verification polling to at most `budget_seconds`
        from now (e.g. remaining `ApplyRequest` deadline budget). Pass `None` to clear.
        """
        with self._lock:
            if budget_seconds is None:
                self._verification_budget_deadline_monotonic = None
            else:
                self._verification_budget_deadline_monotonic = time.monotonic() + max(
                    0.0, float(budget_seconds)
                )

    @property
    def evidence_mode(self) -> EvidenceMode:
        return EvidenceMode.LIVE_OVS

    @property
    def config(self) -> RyuDriverConfig:
        return self._config

    @property
    def connected_dpids(self) -> tuple[int, ...]:
        with self._lock:
            return tuple(sorted(self._datapaths.keys()))

    @property
    def all_expected_switches_connected(self) -> bool:
        with self._lock:
            return self._expected_dpids.issubset(self._datapaths.keys())

    @property
    def disconnect_events(self) -> tuple[tuple[int, str], ...]:
        with self._lock:
            return tuple(self._disconnect_events)

    @property
    def ignored_stale_events(self) -> tuple[tuple[int, str], ...]:
        with self._lock:
            return tuple(self._ignored_stale_events)

    def get_connection_epoch(self, dpid: int) -> int:
        """Return the monotonically increasing connection epoch for `dpid` (`0` if never connected)."""
        with self._lock:
            return self._connection_epochs.get(int(dpid), 0)

    def get_active_datapath_id(self, dpid: int) -> Optional[int]:
        """Return `id(datapath)` for the currently active datapath on `dpid`, or `None`."""
        with self._lock:
            return self._datapath_identities.get(int(dpid))

    def get_installed_rule_count(
        self,
        *,
        dpid: Optional[int] = None,
        flow_group_id: Optional[str] = None,
    ) -> int:
        """
        Return the locally tracked count of active flow rules installed via this driver
        in O(1)/O(N_rules) memory without issuing extra `OFPFlowStatsRequest` round-trips
        during post-apply breakdown reporting.
        """
        with self._lock:
            count = 0
            for (r_dpid, _tid, _prio, _mkey), fg_id in self._tracked_rules.items():
                if dpid is not None and r_dpid != dpid:
                    continue
                if flow_group_id is not None and fg_id != flow_group_id:
                    continue
                count += 1
            return count

    def get_rule_generation(self, rule: OpenFlowRuleSpec) -> int:
        """Return the current rule generation counter for `(dpid, table_id, priority, match_tuple_key)`."""
        key = (rule.dpid, rule.table_id, rule.priority, rule.match.match_tuple_key)
        with self._lock:
            return self._rule_generations.get(key, 0)

    # -------------------------------------------------------------------------
    # Datapath Connection Lifecycle
    # -------------------------------------------------------------------------

    def register_datapath(self, datapath: Any) -> bool:
        """
        Register an OpenFlow 1.3 switch datapath.
        Returns `True` if this replaced a different active datapath for `dpid`.
        """
        dpid = int(getattr(datapath, "id"))
        if self._config.strict_dpid_validation and dpid not in self._expected_dpids:
            raise SwitchDriverError(
                f"Unexpected switch DPID {dpid}; expected one of {sorted(self._expected_dpids)}."
            )
        ofproto = getattr(datapath, "ofproto", None)
        ofp_version = getattr(ofproto, "OFP_VERSION", None)
        if ofp_version is not None and int(ofp_version) != 0x04:
            raise SwitchDriverError(
                f"Switch DPID {dpid} negotiated OpenFlow version {ofp_version:#x}, "
                "but OpenFlow 1.3 (0x04) is required."
            )
        with self._lock:
            existing = self._datapaths.get(dpid)
            if existing is datapath:
                # Duplicate features event on the exact same active datapath instance
                return False
            replaced = existing is not None
            self._connection_epochs[dpid] = self._connection_epochs.get(dpid, 0) + 1
            self._datapaths[dpid] = datapath
            self._datapath_identities[dpid] = id(datapath)
            self._clear_baseline_counts_for_dpid(dpid)
            if replaced:
                self._fail_pending_waiters_for_dpid(
                    dpid, reason=f"DUPLICATE_SWITCH_RECONNECT_DPID_{dpid}"
                )
            return replaced

    def unregister_datapath(
        self,
        dpid: Optional[int],
        reason: str = "SWITCH_DISCONNECTED",
        *,
        datapath: Optional[Any] = None,
    ) -> bool:
        """
        Unregister a disconnected switch and fail any pending barrier/stats waiters.
        If `dpid` is `None` (and `datapath.id` is `None`, e.g. an unhandshaked socket closed
        before `OFPT_FEATURES_REPLY`), records an ignored pre-handshake disconnect and returns `False`.
        If `datapath` is supplied and does not match the currently active datapath for `dpid`
        (e.g. a late `DEAD_DISPATCHER` from an already-replaced connection), ignores the stale
        event and returns `False`.
        """
        with self._lock:
            eff_dpid = dpid if dpid is not None else getattr(datapath, "id", None)
            if eff_dpid is None:
                self._ignored_stale_events.append(
                    (0, f"UNHANDSHAKED_DISCONNECT_IGNORED:{reason}")
                )
                return False
            dpid_int = int(eff_dpid)
            active_dp = self._datapaths.get(dpid_int)
            if datapath is not None and active_dp is not None and active_dp is not datapath:
                self._ignored_stale_events.append(
                    (dpid_int, f"STALE_UNREGISTER_IGNORED:{reason}:old_id={id(datapath)}")
                )
                return False
            if active_dp is None and datapath is not None:
                self._ignored_stale_events.append(
                    (dpid_int, f"UNREGISTER_ALREADY_DISCONNECTED:{reason}")
                )
                return False
            self._datapaths.pop(dpid_int, None)
            self._datapath_identities.pop(dpid_int, None)
            self._clear_baseline_counts_for_dpid(dpid_int)
            self._disconnect_events.append((dpid_int, reason))
            self._fail_pending_waiters_for_dpid(dpid_int, reason=reason)
            return True

    def _clear_baseline_counts_for_dpid(self, dpid: int) -> None:
        for k in [k for k in self._baseline_packet_counts if k[0] == dpid]:
            self._baseline_packet_counts.pop(k, None)
        for rk in [rk for rk in self._tracked_rules if rk[0] == dpid]:
            self._tracked_rules.pop(rk, None)

    def _fail_pending_waiters_for_dpid(self, dpid: int, *, reason: str) -> None:
        for (p_dpid, xid), waiter in list(self._pending_barriers.items()):
            if p_dpid == dpid:
                waiter.confirmed = False
                waiter.error_reason = reason
                waiter.event.set()
        for (p_dpid, xid), waiter in list(self._pending_flow_stats.items()):
            if p_dpid == dpid:
                waiter.error_reason = reason
                waiter.event.set()
        for (p_dpid, xid), waiter in list(self._pending_port_desc.items()):
            if p_dpid == dpid:
                waiter.error_reason = reason
                waiter.event.set()

    def _get_datapath(self, dpid: int) -> Any:
        with self._lock:
            dp = self._datapaths.get(int(dpid))
        if dp is None:
            raise SwitchDriverError(f"Switch DPID {dpid} is not connected.")
        return dp

    def _next_xid(self, datapath: Any, msg: Any) -> int:
        if hasattr(datapath, "set_xid"):
            try:
                xid = datapath.set_xid(msg)
                if xid is not None:
                    return int(xid)
            except Exception:
                pass
        with self._lock:
            self._xid_counter += 1
            xid = self._xid_counter
        try:
            setattr(msg, "xid", xid)
        except Exception:
            pass
        return xid

    def _record_log(
        self,
        *,
        op_type: str,
        xid: int,
        dpid: int,
        switch_id: str,
        phase: SwitchPhaseTag,
        flow_group_id: Optional[str],
        path_id: Optional[str],
        hop_stage: Any,
        out_port: Optional[int],
        success: bool,
        timed_out: bool = False,
        error_reason: Optional[str] = None,
        command: Optional[FlowModCommand] = None,
    ) -> None:
        with self._lock:
            self._seq_counter += 1
            self._op_log.append(
                SwitchOperationLogEntry(
                    seq=self._seq_counter,
                    op_type=op_type,
                    xid=xid,
                    dpid=dpid,
                    switch_id=switch_id,
                    phase=phase,
                    flow_group_id=flow_group_id,
                    path_id=path_id,
                    hop_stage=hop_stage,
                    out_port=out_port,
                    success=success,
                    timed_out=timed_out,
                    error_reason=error_reason,
                    command=command,
                )
            )

    def _switch_id_for_dpid(self, dpid: int) -> str:
        try:
            return self._topology.get_switch_by_dpid(dpid).switch_id
        except Exception:
            return f"dpid:{dpid}"

    # -------------------------------------------------------------------------
    # SwitchDriverProtocol Implementation
    # -------------------------------------------------------------------------

    def send_flow_mod(
        self,
        rule: OpenFlowRuleSpec,
        command: FlowModCommand,
        *,
        phase: SwitchPhaseTag,
    ) -> FlowModReceipt:
        dp = self._get_datapath(rule.dpid)
        ofproto = dp.ofproto
        parser = dp.ofproto_parser

        if command == FlowModCommand.ADD:
            ofp_cmd = ofproto.OFPFC_ADD
        elif command == FlowModCommand.MODIFY_STRICT:
            ofp_cmd = ofproto.OFPFC_MODIFY_STRICT
        elif command == FlowModCommand.DELETE_STRICT:
            ofp_cmd = ofproto.OFPFC_DELETE_STRICT
        else:
            raise SwitchDriverError(f"Unsupported FlowModCommand: {command!r}")

        match = parser.OFPMatch(**rule.match.to_openflow_match_dict())
        wire_out_port = rule.out_port
        inj_fm = self._consume_test_only_fault(
            "FLOW_MOD", dpid=rule.dpid, phase=phase, flow_group_id=rule.flow_group_id
        )
        if inj_fm is not None:
            inj_id = str(inj_fm["fault_id"])
            inj_seed = inj_fm.get("fault_seed")
            if inj_id in ("F10", "F11"):
                err = f"{inj_id}_INJECTED_FLOWMOD_REJECT_SEED_{inj_seed}"
                with self._lock:
                    self._xid_counter += 1
                    xid_rej = self._xid_counter
                self._record_log(
                    op_type="FLOW_MOD",
                    xid=xid_rej,
                    dpid=rule.dpid,
                    switch_id=rule.switch_id,
                    phase=phase,
                    flow_group_id=rule.flow_group_id,
                    path_id=rule.path_id,
                    hop_stage=rule.hop_stage,
                    out_port=rule.out_port,
                    success=False,
                    error_reason=err,
                    command=command,
                )
                return FlowModReceipt(
                    xid=xid_rej,
                    dpid=rule.dpid,
                    switch_id=rule.switch_id,
                    command=command,
                    flow_group_id=rule.flow_group_id,
                    path_id=rule.path_id,
                    hop_stage=rule.hop_stage,
                    out_port=rule.out_port,
                    phase=phase,
                    accepted=False,
                    error_reason=err,
                )
            if inj_id == "F12" and inj_fm.get("wrong_out_port") is not None:
                wire_out_port = int(inj_fm["wrong_out_port"])
        actions = [parser.OFPActionOutput(wire_out_port)]
        instructions = [
            parser.OFPInstructionActions(ofproto.OFPIT_APPLY_ACTIONS, actions)
        ]

        out_port_field = (
            rule.out_port
            if command == FlowModCommand.DELETE_STRICT
            else getattr(ofproto, "OFPP_ANY", 0xFFFFFFFF)
        )
        out_group_field = getattr(ofproto, "OFPG_ANY", 0xFFFFFFFF)
        cookie_mask = (
            0xFFFFFFFFFFFFFFFF
            if command in (FlowModCommand.MODIFY_STRICT, FlowModCommand.DELETE_STRICT)
            else 0
        )

        base_flags = getattr(ofproto, "OFPFF_SEND_FLOW_REM", 0)
        if command in (FlowModCommand.ADD, FlowModCommand.MODIFY_STRICT):
            base_flags = base_flags | getattr(ofproto, "OFPFF_RESET_COUNTS", 0x0004)

        msg = parser.OFPFlowMod(
            datapath=dp,
            cookie=rule.cookie_int,
            cookie_mask=cookie_mask,
            table_id=rule.table_id,
            command=ofp_cmd,
            idle_timeout=self._config.idle_timeout_s,
            hard_timeout=self._config.hard_timeout_s,
            priority=rule.priority,
            buffer_id=getattr(ofproto, "OFP_NO_BUFFER", 0xFFFFFFFF),
            out_port=out_port_field,
            out_group=out_group_field,
            flags=base_flags,
            match=match,
            instructions=instructions,
        )
        xid = self._next_xid(dp, msg)
        gen_key = (rule.dpid, rule.table_id, rule.priority, rule.match.match_tuple_key)
        with self._lock:
            conn_epoch = self._connection_epochs.get(rule.dpid, 0)
            self._flowmod_xids_by_dpid.setdefault(rule.dpid, []).append((conn_epoch, xid))
            self._rule_generations[gen_key] = self._rule_generations.get(gen_key, 0) + 1
            for bk in [
                bk
                for bk in self._baseline_packet_counts
                if bk[0] == rule.dpid and bk[1] == rule.flow_group_id
            ]:
                self._baseline_packet_counts.pop(bk, None)

        try:
            accepted = dp.send_msg(msg)
            if accepted is False:
                err = f"SEND_MSG_FAILED_DPID_{rule.dpid}"
                self._record_log(
                    op_type="FLOW_MOD",
                    xid=xid,
                    dpid=rule.dpid,
                    switch_id=rule.switch_id,
                    phase=phase,
                    flow_group_id=rule.flow_group_id,
                    path_id=rule.path_id,
                    hop_stage=rule.hop_stage,
                    out_port=rule.out_port,
                    success=False,
                    error_reason=err,
                    command=command,
                )
                return FlowModReceipt(
                    xid=xid,
                    dpid=rule.dpid,
                    switch_id=rule.switch_id,
                    command=command,
                    flow_group_id=rule.flow_group_id,
                    path_id=rule.path_id,
                    hop_stage=rule.hop_stage,
                    out_port=rule.out_port,
                    phase=phase,
                    accepted=False,
                    error_reason=err,
                )
        except Exception as exc:
            err = f"FLOWMOD_SEND_EXCEPTION:{exc}"
            self._record_log(
                op_type="FLOW_MOD",
                xid=xid,
                dpid=rule.dpid,
                switch_id=rule.switch_id,
                phase=phase,
                flow_group_id=rule.flow_group_id,
                path_id=rule.path_id,
                hop_stage=rule.hop_stage,
                out_port=rule.out_port,
                success=False,
                error_reason=err,
                command=command,
            )
            return FlowModReceipt(
                xid=xid,
                dpid=rule.dpid,
                switch_id=rule.switch_id,
                command=command,
                flow_group_id=rule.flow_group_id,
                path_id=rule.path_id,
                hop_stage=rule.hop_stage,
                out_port=rule.out_port,
                phase=phase,
                accepted=False,
                error_reason=err,
            )

        with self._lock:
            if command in (FlowModCommand.ADD, FlowModCommand.MODIFY_STRICT):
                self._tracked_rules[gen_key] = rule.flow_group_id
            elif command == FlowModCommand.DELETE_STRICT:
                self._tracked_rules.pop(gen_key, None)

        self._record_log(
            op_type="FLOW_MOD",
            xid=xid,
            dpid=rule.dpid,
            switch_id=rule.switch_id,
            phase=phase,
            flow_group_id=rule.flow_group_id,
            path_id=rule.path_id,
            hop_stage=rule.hop_stage,
            out_port=rule.out_port,
            success=True,
            command=command,
        )
        return FlowModReceipt(
            xid=xid,
            dpid=rule.dpid,
            switch_id=rule.switch_id,
            command=command,
            flow_group_id=rule.flow_group_id,
            path_id=rule.path_id,
            hop_stage=rule.hop_stage,
            out_port=rule.out_port,
            phase=phase,
            accepted=True,
        )

    def send_barrier(
        self,
        dpid: int,
        *,
        phase: SwitchPhaseTag,
    ) -> BarrierReceipt:
        dp = self._get_datapath(dpid)
        parser = dp.ofproto_parser
        switch_id = self._switch_id_for_dpid(dpid)

        inj_bar = self._consume_test_only_fault("BARRIER", dpid=dpid, phase=phase)
        if inj_bar is not None:
            with self._lock:
                self._xid_counter += 1
                xid_to = self._xid_counter
            err = f"F09_INJECTED_BARRIER_TIMEOUT_DPID_{dpid}_SEED_{inj_bar.get('fault_seed')}"
            self._record_log(
                op_type="BARRIER",
                xid=xid_to,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                flow_group_id=None,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                timed_out=True,
                error_reason=err,
            )
            return BarrierReceipt(
                xid=xid_to,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                confirmed=False,
                timed_out=True,
                error_reason=err,
            )

        msg = parser.OFPBarrierRequest(dp)
        xid = self._next_xid(dp, msg)
        with self._lock:
            conn_epoch = self._connection_epochs.get(dpid, 0)
            waiter = _PendingBarrier(
                dpid=dpid,
                xid=xid,
                phase=phase,
                event=self._event_factory(),
                conn_epoch=conn_epoch,
                datapath_id=id(dp),
            )
            self._pending_barriers[(dpid, xid)] = waiter

        try:
            sent = dp.send_msg(msg)
            if sent is False:
                with self._lock:
                    self._pending_barriers.pop((dpid, xid), None)
                err = f"BARRIER_SEND_FAILED_DPID_{dpid}"
                self._record_log(
                    op_type="BARRIER",
                    xid=xid,
                    dpid=dpid,
                    switch_id=switch_id,
                    phase=phase,
                    flow_group_id=None,
                    path_id=None,
                    hop_stage=None,
                    out_port=None,
                    success=False,
                    error_reason=err,
                )
                return BarrierReceipt(
                    xid=xid,
                    dpid=dpid,
                    switch_id=switch_id,
                    phase=phase,
                    confirmed=False,
                    error_reason=err,
                )
            signaled = waiter.event.wait(timeout=self._config.barrier_timeout_s)
        finally:
            with self._lock:
                self._pending_barriers.pop((dpid, xid), None)
                recent_err = self._pop_recent_flowmod_error_locked(dpid)

        if not signaled:
            err = f"BARRIER_TIMEOUT_DPID_{dpid}_XID_{xid}"
            self._record_log(
                op_type="BARRIER",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                flow_group_id=None,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                timed_out=True,
                error_reason=err,
            )
            return BarrierReceipt(
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                confirmed=False,
                timed_out=True,
                error_reason=err,
            )

        if waiter.error_reason is not None or recent_err is not None or not waiter.confirmed:
            err = waiter.error_reason or recent_err or "BARRIER_NOT_CONFIRMED"
            self._record_log(
                op_type="BARRIER",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                flow_group_id=None,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                error_reason=err,
            )
            return BarrierReceipt(
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=phase,
                confirmed=False,
                error_reason=err,
            )

        self._record_log(
            op_type="BARRIER",
            xid=xid,
            dpid=dpid,
            switch_id=switch_id,
            phase=phase,
            flow_group_id=None,
            path_id=None,
            hop_stage=None,
            out_port=None,
            success=True,
        )
        return BarrierReceipt(
            xid=xid,
            dpid=dpid,
            switch_id=switch_id,
            phase=phase,
            confirmed=True,
        )

    def _pop_recent_flowmod_error_locked(self, dpid: int) -> Optional[str]:
        active_epoch = self._connection_epochs.get(dpid, 0)
        xids = self._flowmod_xids_by_dpid.pop(dpid, [])
        for epoch, xid in xids:
            err = self._recent_flowmod_errors.pop((dpid, epoch, xid), None)
            if err is not None and epoch == active_epoch:
                return err
        return None

    def read_flow_stats(
        self,
        dpid: int,
        *,
        flow_group_id: Optional[str] = None,
        cookie_int: Optional[int] = None,
    ) -> tuple[SwitchFlowStatsEntry, ...]:
        dp = self._get_datapath(dpid)
        ofproto = dp.ofproto
        parser = dp.ofproto_parser
        switch_id = self._switch_id_for_dpid(dpid)

        inj_fs = self._consume_test_only_fault(
            "FLOW_STATS", dpid=dpid, phase=SwitchPhaseTag.VERIFICATION, flow_group_id=flow_group_id
        )
        if inj_fs is not None:
            err = f"F09_INJECTED_FLOWSTATS_TIMEOUT_DPID_{dpid}_SEED_{inj_fs.get('fault_seed')}"
            with self._lock:
                self._xid_counter += 1
                xid_fs = self._xid_counter
            self._record_log(
                op_type="FLOW_STATS",
                xid=xid_fs,
                dpid=dpid,
                switch_id=switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=flow_group_id,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                timed_out=True,
                error_reason=err,
            )
            raise SwitchDriverError(err)

        eff_cookie = cookie_int
        if eff_cookie is None and flow_group_id is not None:
            eff_cookie = int(flow_group_id, 16)

        cookie_val = eff_cookie if eff_cookie is not None else 0
        cookie_mask = 0xFFFFFFFFFFFFFFFF if eff_cookie is not None else 0

        msg = parser.OFPFlowStatsRequest(
            datapath=dp,
            flags=0,
            table_id=getattr(ofproto, "OFPTT_ALL", 0xFF),
            out_port=getattr(ofproto, "OFPP_ANY", 0xFFFFFFFF),
            out_group=getattr(ofproto, "OFPG_ANY", 0xFFFFFFFF),
            cookie=cookie_val,
            cookie_mask=cookie_mask,
            match=parser.OFPMatch(),
        )
        xid = self._next_xid(dp, msg)
        with self._lock:
            conn_epoch = self._connection_epochs.get(dpid, 0)
            waiter = _PendingFlowStats(
                dpid=dpid,
                xid=xid,
                event=self._event_factory(),
                conn_epoch=conn_epoch,
                datapath_id=id(dp),
            )
            self._pending_flow_stats[(dpid, xid)] = waiter

        try:
            sent = dp.send_msg(msg)
            if sent is False:
                raise SwitchDriverError(f"FlowStatsRequest send failed on DPID {dpid}.")
            signaled = waiter.event.wait(timeout=self._config.flow_stats_timeout_s)
        finally:
            with self._lock:
                self._pending_flow_stats.pop((dpid, xid), None)

        if not signaled:
            self._record_log(
                op_type="FLOW_STATS",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=flow_group_id,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                timed_out=True,
                error_reason=f"FLOW_STATS_TIMEOUT_DPID_{dpid}",
            )
            raise SwitchTimeoutError(
                f"FlowStats timeout on switch '{switch_id}' (DPID={dpid}, xid={xid})."
            )

        if waiter.error_reason is not None:
            self._record_log(
                op_type="FLOW_STATS",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=flow_group_id,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                error_reason=waiter.error_reason,
            )
            raise SwitchDriverError(waiter.error_reason)

        entries: list[SwitchFlowStatsEntry] = []
        for stat in waiter.raw_stats:
            stat_cookie = int(getattr(stat, "cookie", 0))
            fg_id = flow_group_id or f"0x{stat_cookie:X}"
            if flow_group_id is not None and stat_cookie != int(flow_group_id, 16):
                continue
            out_port = _extract_ofp_out_port(stat, ofproto)
            if out_port is None:
                continue
            match_spec = _ofp_match_to_flow_match_spec(
                getattr(stat, "match_spec", getattr(stat, "match", None)),
                flow_group_id=fg_id,
                cookie_int=stat_cookie,
            )
            if match_spec is None:
                continue
            entries.append(
                SwitchFlowStatsEntry(
                    dpid=dpid,
                    switch_id=switch_id,
                    table_id=int(getattr(stat, "table_id", 0)),
                    priority=int(getattr(stat, "priority", 0)),
                    cookie_int=stat_cookie,
                    cookie_hex=f"0x{stat_cookie:X}",
                    flow_group_id=fg_id,
                    path_id="",  # Resolved by RuleVerifier from exact match/out_port
                    match=match_spec,
                    out_port=out_port,
                    packet_count=int(getattr(stat, "packet_count", 0)),
                    byte_count=int(getattr(stat, "byte_count", 0)),
                )
            )

        self._record_log(
            op_type="FLOW_STATS",
            xid=xid,
            dpid=dpid,
            switch_id=switch_id,
            phase=SwitchPhaseTag.VERIFICATION,
            flow_group_id=flow_group_id,
            path_id=None,
            hop_stage=None,
            out_port=None,
            success=True,
        )
        return tuple(entries)

    def read_port_desc(self, dpid: int) -> tuple[SwitchPortDescEntry, ...]:
        """
        Query OpenFlow 1.3 `OFPPortDescStatsRequest` (`OFPMP_PORT_DESC`) from switch `dpid`
        and return the live `SwitchPortDescEntry` tuple (`Phase 7.5`).
        """
        dp = self._get_datapath(dpid)
        ofproto = dp.ofproto
        parser = dp.ofproto_parser
        switch_id = self._switch_id_for_dpid(dpid)

        if hasattr(parser, "OFPPortDescStatsRequest"):
            msg = parser.OFPPortDescStatsRequest(dp, 0)
        else:
            raise SwitchDriverError(
                f"Datapath parser on DPID {dpid} does not support OFPPortDescStatsRequest."
            )
        xid = self._next_xid(dp, msg)
        with self._lock:
            conn_epoch = self._connection_epochs.get(dpid, 0)
            waiter = _PendingPortDesc(
                dpid=dpid,
                xid=xid,
                event=self._event_factory(),
                conn_epoch=conn_epoch,
                datapath_id=id(dp),
            )
            self._pending_port_desc[(dpid, xid)] = waiter

        try:
            sent = dp.send_msg(msg)
            if sent is False:
                raise SwitchDriverError(f"PortDescStatsRequest send failed on DPID {dpid}.")
            signaled = waiter.event.wait(timeout=self._config.flow_stats_timeout_s)
        finally:
            with self._lock:
                self._pending_port_desc.pop((dpid, xid), None)

        if not signaled:
            self._record_log(
                op_type="PORT_DESC",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=None,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                timed_out=True,
                error_reason=f"PORT_DESC_TIMEOUT_DPID_{dpid}",
            )
            raise SwitchTimeoutError(
                f"PortDesc timeout on switch '{switch_id}' (DPID={dpid}, xid={xid})."
            )

        if waiter.error_reason is not None:
            self._record_log(
                op_type="PORT_DESC",
                xid=xid,
                dpid=dpid,
                switch_id=switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=None,
                path_id=None,
                hop_stage=None,
                out_port=None,
                success=False,
                error_reason=waiter.error_reason,
            )
            raise SwitchDriverError(waiter.error_reason)

        port_down_flag = getattr(ofproto, "OFPPC_PORT_DOWN", 1)
        link_down_flag = getattr(ofproto, "OFPPS_LINK_DOWN", 1)
        ofpp_max = getattr(ofproto, "OFPP_MAX", 0xFFFFFF00)
        entries: list[SwitchPortDescEntry] = []
        for p in waiter.raw_ports:
            p_no = int(getattr(p, "port_no", 0))
            if p_no <= 0 or p_no > int(ofpp_max):
                continue
            raw_name = getattr(p, "name", f"{switch_id}-eth{p_no}")
            if isinstance(raw_name, bytes):
                p_name = raw_name.decode("utf-8", errors="replace").rstrip("\x00")
            else:
                p_name = str(raw_name)
            p_cfg = int(getattr(p, "config", 0))
            p_st = int(getattr(p, "state", 0))
            is_live = ((p_cfg & int(port_down_flag)) == 0) and (
                (p_st & int(link_down_flag)) == 0
            )
            entries.append(
                SwitchPortDescEntry(
                    dpid=dpid,
                    switch_id=switch_id,
                    port_no=p_no,
                    name=p_name,
                    hw_addr=str(getattr(p, "hw_addr", "00:00:00:00:00:00")),
                    config=p_cfg,
                    state=p_st,
                    is_live=is_live,
                )
            )

        self._record_log(
            op_type="PORT_DESC",
            xid=xid,
            dpid=dpid,
            switch_id=switch_id,
            phase=SwitchPhaseTag.VERIFICATION,
            flow_group_id=None,
            path_id=None,
            hop_stage=None,
            out_port=None,
            success=True,
        )
        return tuple(sorted(entries, key=lambda item: item.port_no))

    def snapshot_flow_counters(
        self, compiled_plan: CompiledPathPlan
    ) -> dict[tuple[int, str, str], int]:
        """Record current packet_count per hop as baseline before measuring counter delta."""
        counts: dict[tuple[int, str, str], int] = {}
        for hop in compiled_plan.ordered_hop_rules:
            stats = self.read_flow_stats(
                hop.dpid,
                flow_group_id=hop.flow_group_id,
                cookie_int=hop.cookie_int,
            )
            matched = [
                s
                for s in stats
                if s.out_port == hop.out_port
                and (
                    s.match is None
                    or (s.table_id, s.priority, s.match.match_tuple_key) == hop.table_entry_key
                )
            ]
            pkt_sum = sum(s.packet_count for s in matched)
            key = (hop.dpid, hop.flow_group_id, compiled_plan.path_id)
            counts[key] = pkt_sum
            with self._lock:
                self._baseline_packet_counts[key] = pkt_sum
        return counts

    def verify_forwarding_counter_or_probe(
        self,
        compiled_plan: CompiledPathPlan,
        *,
        probe_id: Optional[str] = None,
    ) -> ForwardingCheckResult:
        """
        Verify real data-plane forwarding on `compiled_plan` (`Phase 10.1` bounded polling):
        1. If `active_probe_callback` is configured, run real active probe and require confirmation.
        2. Otherwise, read OpenFlow `FlowStats` counters across all 3 hops and verify
           a real positive `packet_count` delta (`>= min_counter_packet_delta`) compared
           to the baseline (never returning `counter_or_probe_ok=True` when counters are 0).
        3. If `counter_verify_timeout_s > 0` and counters have not yet incremented across
           all 3 hops, poll cooperatively (`self._sleep_fn`, eventlet-safe) up to
           `min(counter_verify_timeout_s, remaining ApplyRequest deadline budget)` without
           issuing any `FlowMod`.
        4. Immediately abort polling if any switch reconnects (`conn_epoch` changes),
           any hop rule is replaced (`rule_generation` changes) or goes missing, or a
           counter reset (`pkt_now < prev`) is detected.
        5. Only advance `_baseline_packet_counts` across all 3 hops when `ok == True`
           so a partial/zero check never destroys pre-verification baselines.
        """
        if self._active_probe_callback is not None:
            res = self._active_probe_callback(compiled_plan, probe_id)
            self._record_log(
                op_type="FORWARDING_CHECK",
                xid=0,
                dpid=compiled_plan.source_edge_rule.dpid,
                switch_id=compiled_plan.source_edge_rule.switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=compiled_plan.flow_group_id,
                path_id=compiled_plan.path_id,
                hop_stage=None,
                out_port=compiled_plan.source_edge_rule.out_port,
                success=res.counter_or_probe_ok,
                timed_out=res.timed_out,
                error_reason=res.error_reason,
            )
            return res

        with self._lock:
            initial_epochs = {
                hop.dpid: self._connection_epochs.get(hop.dpid, 0)
                for hop in compiled_plan.ordered_hop_rules
            }
            initial_generations = {
                hop.dpid: self.get_rule_generation(hop)
                for hop in compiled_plan.ordered_hop_rules
            }
            budget_deadline = self._verification_budget_deadline_monotonic

        timeout_s = max(0.0, float(self._config.counter_verify_timeout_s))
        poll_interval_s = max(0.01, float(self._config.counter_verify_poll_interval_s))
        now_mono = time.monotonic()
        poll_deadline = now_mono + timeout_s
        if budget_deadline is not None:
            poll_deadline = min(poll_deadline, budget_deadline)

        attempt = 0
        min_delta = 0
        observed_counts: dict[tuple[int, str, str], int] = {}

        while True:
            attempt += 1
            # Detect switch reconnect or rule replacement during polling
            with self._lock:
                for hop in compiled_plan.ordered_hop_rules:
                    if self._connection_epochs.get(hop.dpid, 0) != initial_epochs[hop.dpid]:
                        err = f"DATAPATH_RECONNECTED_DURING_VERIFY_DPID_{hop.dpid}"
                        self._record_log(
                            op_type="FORWARDING_CHECK",
                            xid=0,
                            dpid=compiled_plan.source_edge_rule.dpid,
                            switch_id=compiled_plan.source_edge_rule.switch_id,
                            phase=SwitchPhaseTag.VERIFICATION,
                            flow_group_id=compiled_plan.flow_group_id,
                            path_id=compiled_plan.path_id,
                            hop_stage=None,
                            out_port=compiled_plan.source_edge_rule.out_port,
                            success=False,
                            error_reason=err,
                        )
                        return ForwardingCheckResult(
                            flow_group_id=compiled_plan.flow_group_id,
                            checked_path_id=compiled_plan.path_id,
                            actual_forwarded_path_id=None,
                            counter_or_probe_ok=False,
                            probe_id=probe_id,
                            packet_delta=0,
                            error_reason=err,
                        )
                    if self.get_rule_generation(hop) != initial_generations[hop.dpid]:
                        err = f"RULE_REPLACED_DURING_VERIFY_DPID_{hop.dpid}"
                        self._record_log(
                            op_type="FORWARDING_CHECK",
                            xid=0,
                            dpid=compiled_plan.source_edge_rule.dpid,
                            switch_id=compiled_plan.source_edge_rule.switch_id,
                            phase=SwitchPhaseTag.VERIFICATION,
                            flow_group_id=compiled_plan.flow_group_id,
                            path_id=compiled_plan.path_id,
                            hop_stage=None,
                            out_port=compiled_plan.source_edge_rule.out_port,
                            success=False,
                            error_reason=err,
                        )
                        return ForwardingCheckResult(
                            flow_group_id=compiled_plan.flow_group_id,
                            checked_path_id=compiled_plan.path_id,
                            actual_forwarded_path_id=None,
                            counter_or_probe_ok=False,
                            probe_id=probe_id,
                            packet_delta=0,
                            error_reason=err,
                        )

            hop_deltas: list[int] = []
            observed_counts = {}
            counter_reset_keys: dict[tuple[int, str, str], int] = {}

            for hop in compiled_plan.ordered_hop_rules:
                stats = self.read_flow_stats(
                    hop.dpid,
                    flow_group_id=hop.flow_group_id,
                    cookie_int=hop.cookie_int,
                )
                matched = [
                    s
                    for s in stats
                    if s.out_port == hop.out_port
                    and (
                        s.match is None
                        or (s.table_id, s.priority, s.match.match_tuple_key) == hop.table_entry_key
                    )
                ]
                if not matched:
                    err = f"MISSING_HOP_RULE_ON_{hop.switch_id}_OUTPORT_{hop.out_port}"
                    self._record_log(
                        op_type="FORWARDING_CHECK",
                        xid=0,
                        dpid=compiled_plan.source_edge_rule.dpid,
                        switch_id=compiled_plan.source_edge_rule.switch_id,
                        phase=SwitchPhaseTag.VERIFICATION,
                        flow_group_id=compiled_plan.flow_group_id,
                        path_id=compiled_plan.path_id,
                        hop_stage=None,
                        out_port=compiled_plan.source_edge_rule.out_port,
                        success=False,
                        error_reason=err,
                    )
                    return ForwardingCheckResult(
                        flow_group_id=compiled_plan.flow_group_id,
                        checked_path_id=compiled_plan.path_id,
                        actual_forwarded_path_id=None,
                        counter_or_probe_ok=False,
                        probe_id=probe_id,
                        packet_delta=0,
                        error_reason=err,
                    )
                pkt_now = sum(s.packet_count for s in matched)
                key = (hop.dpid, hop.flow_group_id, compiled_plan.path_id)
                observed_counts[key] = pkt_now
                with self._lock:
                    prev = self._baseline_packet_counts.get(key, 0)
                if pkt_now < prev:
                    counter_reset_keys[key] = pkt_now
                    hop_deltas.append(0)
                else:
                    hop_deltas.append(pkt_now - prev)

            if counter_reset_keys:
                with self._lock:
                    for k, new_val in counter_reset_keys.items():
                        self._baseline_packet_counts[k] = new_val
                err_reason = "COUNTER_RESET_DETECTED"
                self._record_log(
                    op_type="FORWARDING_CHECK",
                    xid=0,
                    dpid=compiled_plan.source_edge_rule.dpid,
                    switch_id=compiled_plan.source_edge_rule.switch_id,
                    phase=SwitchPhaseTag.VERIFICATION,
                    flow_group_id=compiled_plan.flow_group_id,
                    path_id=compiled_plan.path_id,
                    hop_stage=None,
                    out_port=compiled_plan.source_edge_rule.out_port,
                    success=False,
                    error_reason=err_reason,
                )
                return ForwardingCheckResult(
                    flow_group_id=compiled_plan.flow_group_id,
                    checked_path_id=compiled_plan.path_id,
                    actual_forwarded_path_id=None,
                    counter_or_probe_ok=False,
                    probe_id=probe_id,
                    packet_delta=0,
                    error_reason=err_reason,
                )

            min_delta = min(hop_deltas) if hop_deltas else 0
            if min_delta >= self._config.min_counter_packet_delta:
                with self._lock:
                    for k, pkt_val in observed_counts.items():
                        self._baseline_packet_counts[k] = pkt_val
                self._record_log(
                    op_type="FORWARDING_CHECK",
                    xid=0,
                    dpid=compiled_plan.source_edge_rule.dpid,
                    switch_id=compiled_plan.source_edge_rule.switch_id,
                    phase=SwitchPhaseTag.VERIFICATION,
                    flow_group_id=compiled_plan.flow_group_id,
                    path_id=compiled_plan.path_id,
                    hop_stage=None,
                    out_port=compiled_plan.source_edge_rule.out_port,
                    success=True,
                    error_reason=None,
                )
                return ForwardingCheckResult(
                    flow_group_id=compiled_plan.flow_group_id,
                    checked_path_id=compiled_plan.path_id,
                    actual_forwarded_path_id=compiled_plan.path_id,
                    counter_or_probe_ok=True,
                    probe_id=probe_id,
                    packet_delta=min_delta,
                    error_reason=None,
                )

            remaining_s = poll_deadline - time.monotonic()
            if remaining_s <= 0.0:
                break
            self._sleep_fn(min(poll_interval_s, remaining_s))

        err_reason = "NO_REAL_COUNTER_DELTA_OR_ACTIVE_PROBE"
        self._record_log(
            op_type="FORWARDING_CHECK",
            xid=0,
            dpid=compiled_plan.source_edge_rule.dpid,
            switch_id=compiled_plan.source_edge_rule.switch_id,
            phase=SwitchPhaseTag.VERIFICATION,
            flow_group_id=compiled_plan.flow_group_id,
            path_id=compiled_plan.path_id,
            hop_stage=None,
            out_port=compiled_plan.source_edge_rule.out_port,
            success=False,
            timed_out=(attempt > 1),
            error_reason=err_reason,
        )
        return ForwardingCheckResult(
            flow_group_id=compiled_plan.flow_group_id,
            checked_path_id=compiled_plan.path_id,
            actual_forwarded_path_id=None,
            counter_or_probe_ok=False,
            probe_id=probe_id,
            packet_delta=min_delta,
            timed_out=(attempt > 1),
            error_reason=err_reason,
        )

    def verify_batch_forwarding_counter_or_probe(
        self,
        compiled_plans: Sequence[CompiledPathPlan],
        *,
        shared_deadline_s: Optional[float] = None,
    ) -> dict[str, ForwardingCheckResult]:
        """
        Phase 12.2: Batched datapath-grouped cooperative forwarding verification with a
        single shared deadline across all flows in `compiled_plans`.

        Safety guarantees (unchanged from single-flow verification):
        - Verifies EVERY hop of EVERY plan (exact `(table_id, priority, match, out_port)`).
        - Uses ONE `OFPFlowStatsRequest` (`cookie=0, cookie_mask=0`) per unique touched
          datapath per poll round, reusing that response across all pending flows on that
          switch to eliminate duplicate FlowStats traffic.
        - Aborts any flow immediately on `conn_epoch` change, `rule_generation` change,
          missing hop rule, or `COUNTER_RESET_DETECTED`.
        - Never uses stale counters, never skips hops, never issues FlowMods during polling,
          and never returns `counter_or_probe_ok=True` without real `delta >= min_delta`.
        """
        if not compiled_plans:
            return {}
        if len(compiled_plans) == 1:
            p0 = compiled_plans[0]
            return {p0.flow_group_id: self.verify_forwarding_counter_or_probe(p0)}

        results: dict[str, ForwardingCheckResult] = {}
        pending: dict[str, CompiledPathPlan] = {p.flow_group_id: p for p in compiled_plans}

        # Record initial connection epochs and rule generations per flow/hop
        initial_epochs: dict[str, dict[int, int]] = {}
        initial_generations: dict[str, dict[int, int]] = {}
        for fid, plan in pending.items():
            initial_epochs[fid] = {
                hop.dpid: self.get_connection_epoch(hop.dpid)
                for hop in plan.ordered_hop_rules
            }
            initial_generations[fid] = {
                hop.dpid: self.get_rule_generation(hop)
                for hop in plan.ordered_hop_rules
            }

        # Single shared batch deadline (never additive per-flow timeouts!)
        eff_timeout_s = max(0.0, float(self._config.counter_verify_timeout_s))
        if shared_deadline_s is not None:
            eff_timeout_s = min(eff_timeout_s, max(0.0, float(shared_deadline_s)))
        with self._lock:
            budget_deadline = self._verification_budget_deadline_monotonic

        poll_interval_s = max(0.01, float(self._config.counter_verify_poll_interval_s))
        poll_deadline = time.monotonic() + eff_timeout_s
        if budget_deadline is not None:
            poll_deadline = min(poll_deadline, budget_deadline)
        last_min_delta: dict[str, int] = {fid: 0 for fid in pending}
        attempt = 0

        while pending:
            attempt += 1

            # 1. Check epoch/generation stability for all still-pending flows
            if attempt > 1:
                aborted: list[str] = []
                for fid, plan in pending.items():
                    for hop in plan.ordered_hop_rules:
                        if self.get_connection_epoch(hop.dpid) != initial_epochs[fid][hop.dpid]:
                            err = f"DATAPATH_RECONNECTED_DURING_VERIFY_DPID_{hop.dpid}"
                            self._record_log(
                                op_type="FORWARDING_CHECK",
                                xid=0,
                                dpid=plan.source_edge_rule.dpid,
                                switch_id=plan.source_edge_rule.switch_id,
                                phase=SwitchPhaseTag.VERIFICATION,
                                flow_group_id=fid,
                                path_id=plan.path_id,
                                hop_stage=None,
                                out_port=plan.source_edge_rule.out_port,
                                success=False,
                                error_reason=err,
                            )
                            results[fid] = ForwardingCheckResult(
                                flow_group_id=fid,
                                checked_path_id=plan.path_id,
                                actual_forwarded_path_id=None,
                                counter_or_probe_ok=False,
                                probe_id=None,
                                packet_delta=0,
                                error_reason=err,
                            )
                            aborted.append(fid)
                            break
                        if self.get_rule_generation(hop) != initial_generations[fid][hop.dpid]:
                            err = f"RULE_REPLACED_DURING_VERIFY_DPID_{hop.dpid}"
                            self._record_log(
                                op_type="FORWARDING_CHECK",
                                xid=0,
                                dpid=plan.source_edge_rule.dpid,
                                switch_id=plan.source_edge_rule.switch_id,
                                phase=SwitchPhaseTag.VERIFICATION,
                                flow_group_id=fid,
                                path_id=plan.path_id,
                                hop_stage=None,
                                out_port=plan.source_edge_rule.out_port,
                                success=False,
                                error_reason=err,
                            )
                            results[fid] = ForwardingCheckResult(
                                flow_group_id=fid,
                                checked_path_id=plan.path_id,
                                actual_forwarded_path_id=None,
                                counter_or_probe_ok=False,
                                probe_id=None,
                                packet_delta=0,
                                error_reason=err,
                            )
                            aborted.append(fid)
                            break
                for fid in aborted:
                    pending.pop(fid, None)
                if not pending:
                    break

            # 2. Group unique DPIDs across all still-pending flows and issue ONE FlowStats per DPID!
            needed_dpids = sorted(
                {hop.dpid for plan in pending.values() for hop in plan.ordered_hop_rules}
            )
            stats_by_dpid: dict[int, tuple[SwitchFlowStatsEntry, ...]] = {}
            dpid_errors: dict[int, str] = {}
            for dpid in needed_dpids:
                try:
                    stats_by_dpid[dpid] = self.read_flow_stats(dpid)
                except Exception as exc:
                    dpid_errors[dpid] = f"FLOW_STATS_ERROR_DPID_{dpid}: {exc}"

            # 3. Evaluate every pending flow against the shared per-switch FlowStats snapshot
            completed_this_round: list[str] = []
            for fid, plan in pending.items():
                hop_deltas: list[int] = []
                observed_counts: dict[tuple[int, str, str], int] = {}
                counter_reset_keys: dict[tuple[int, str, str], int] = {}
                flow_err: Optional[str] = None

                for hop in plan.ordered_hop_rules:
                    if hop.dpid in dpid_errors:
                        flow_err = dpid_errors[hop.dpid]
                        break
                    sw_stats = stats_by_dpid.get(hop.dpid, ())
                    matched = [
                        s
                        for s in sw_stats
                        if s.cookie_int == hop.cookie_int
                        and s.out_port == hop.out_port
                        and (
                            s.match is None
                            or (s.table_id, s.priority, s.match.match_tuple_key) == hop.table_entry_key
                        )
                    ]
                    if not matched:
                        flow_err = f"MISSING_HOP_RULE_ON_{hop.switch_id}_OUTPORT_{hop.out_port}"
                        break
                    pkt_now = sum(s.packet_count for s in matched)
                    key = (hop.dpid, hop.flow_group_id, plan.path_id)
                    observed_counts[key] = pkt_now
                    with self._lock:
                        prev = self._baseline_packet_counts.get(key, 0)
                    if pkt_now < prev:
                        counter_reset_keys[key] = pkt_now
                        hop_deltas.append(0)
                    else:
                        hop_deltas.append(pkt_now - prev)

                if flow_err is not None:
                    self._record_log(
                        op_type="FORWARDING_CHECK",
                        xid=0,
                        dpid=plan.source_edge_rule.dpid,
                        switch_id=plan.source_edge_rule.switch_id,
                        phase=SwitchPhaseTag.VERIFICATION,
                        flow_group_id=fid,
                        path_id=plan.path_id,
                        hop_stage=None,
                        out_port=plan.source_edge_rule.out_port,
                        success=False,
                        error_reason=flow_err,
                    )
                    results[fid] = ForwardingCheckResult(
                        flow_group_id=fid,
                        checked_path_id=plan.path_id,
                        actual_forwarded_path_id=None,
                        counter_or_probe_ok=False,
                        probe_id=None,
                        packet_delta=0,
                        error_reason=flow_err,
                    )
                    completed_this_round.append(fid)
                    continue

                if counter_reset_keys:
                    with self._lock:
                        for k, new_val in counter_reset_keys.items():
                            self._baseline_packet_counts[k] = new_val
                    err_reason = "COUNTER_RESET_DETECTED"
                    self._record_log(
                        op_type="FORWARDING_CHECK",
                        xid=0,
                        dpid=plan.source_edge_rule.dpid,
                        switch_id=plan.source_edge_rule.switch_id,
                        phase=SwitchPhaseTag.VERIFICATION,
                        flow_group_id=fid,
                        path_id=plan.path_id,
                        hop_stage=None,
                        out_port=plan.source_edge_rule.out_port,
                        success=False,
                        error_reason=err_reason,
                    )
                    results[fid] = ForwardingCheckResult(
                        flow_group_id=fid,
                        checked_path_id=plan.path_id,
                        actual_forwarded_path_id=None,
                        counter_or_probe_ok=False,
                        probe_id=None,
                        packet_delta=0,
                        error_reason=err_reason,
                    )
                    completed_this_round.append(fid)
                    continue

                min_delta = min(hop_deltas) if hop_deltas else 0
                last_min_delta[fid] = min_delta
                if min_delta >= self._config.min_counter_packet_delta:
                    with self._lock:
                        for k, pkt_val in observed_counts.items():
                            self._baseline_packet_counts[k] = pkt_val
                    self._record_log(
                        op_type="FORWARDING_CHECK",
                        xid=0,
                        dpid=plan.source_edge_rule.dpid,
                        switch_id=plan.source_edge_rule.switch_id,
                        phase=SwitchPhaseTag.VERIFICATION,
                        flow_group_id=fid,
                        path_id=plan.path_id,
                        hop_stage=None,
                        out_port=plan.source_edge_rule.out_port,
                        success=True,
                        error_reason=None,
                    )
                    results[fid] = ForwardingCheckResult(
                        flow_group_id=fid,
                        checked_path_id=plan.path_id,
                        actual_forwarded_path_id=plan.path_id,
                        counter_or_probe_ok=True,
                        probe_id=None,
                        packet_delta=min_delta,
                        error_reason=None,
                    )
                    completed_this_round.append(fid)

            for fid in completed_this_round:
                pending.pop(fid, None)

            if not pending:
                break
            remaining_s = poll_deadline - time.monotonic()
            if remaining_s <= 0.0:
                break
            self._sleep_fn(min(poll_interval_s, remaining_s))

        # Any flows still pending at shared batch deadline -> honest failure (never fake APPLIED!)
        for fid, plan in pending.items():
            err_reason = "NO_REAL_COUNTER_DELTA_OR_ACTIVE_PROBE"
            self._record_log(
                op_type="FORWARDING_CHECK",
                xid=0,
                dpid=plan.source_edge_rule.dpid,
                switch_id=plan.source_edge_rule.switch_id,
                phase=SwitchPhaseTag.VERIFICATION,
                flow_group_id=fid,
                path_id=plan.path_id,
                hop_stage=None,
                out_port=plan.source_edge_rule.out_port,
                success=False,
                timed_out=(attempt > 1),
                error_reason=err_reason,
            )
            results[fid] = ForwardingCheckResult(
                flow_group_id=fid,
                checked_path_id=plan.path_id,
                actual_forwarded_path_id=None,
                counter_or_probe_ok=False,
                probe_id=None,
                packet_delta=last_min_delta.get(fid, 0),
                timed_out=(attempt > 1),
                error_reason=err_reason,
            )

        return results

    def get_operation_log(self) -> tuple[SwitchOperationLogEntry, ...]:
        with self._lock:
            return tuple(self._op_log)

    # -------------------------------------------------------------------------
    # Ryu / OS-Ken Event Callbacks (Non-Blocking & Connection-Epoch Safe)
    # -------------------------------------------------------------------------

    def _is_stale_datapath_locked(self, dpid: int, dp: Any) -> bool:
        """Return True if `dp` is from an outdated/replaced connection for `dpid`."""
        if dp is None:
            return False
        active_dp = self._datapaths.get(dpid)
        if active_dp is not None and active_dp is not dp:
            return True
        return False

    def handle_barrier_reply(self, ev: Any) -> None:
        msg = getattr(ev, "msg", ev)
        dp = getattr(msg, "datapath", None)
        dpid = int(getattr(dp, "id", getattr(ev, "dpid", 0)))
        xid = int(getattr(msg, "xid", 0))
        with self._lock:
            if self._is_stale_datapath_locked(dpid, dp):
                self._ignored_stale_events.append(
                    (dpid, f"STALE_BARRIER_REPLY_XID_{xid}")
                )
                return
            waiter = self._pending_barriers.get((dpid, xid))
            if waiter is None:
                self._ignored_stale_events.append(
                    (dpid, f"LATE_OR_UNKNOWN_BARRIER_REPLY_XID_{xid}")
                )
                return
            if waiter.conn_epoch != self._connection_epochs.get(dpid, 0):
                self._ignored_stale_events.append(
                    (dpid, f"EPOCH_MISMATCH_BARRIER_REPLY_XID_{xid}")
                )
                return
            waiter.confirmed = True
            waiter.event.set()

    def handle_flow_stats_reply(self, ev: Any) -> None:
        msg = getattr(ev, "msg", ev)
        dp = getattr(msg, "datapath", None)
        dpid = int(getattr(dp, "id", getattr(ev, "dpid", 0)))
        xid = int(getattr(msg, "xid", 0))
        ofproto = getattr(dp, "ofproto", None) if dp is not None else None
        more_flag = getattr(ofproto, "OFPMPF_REPLY_MORE", 0x0001)
        flags = int(getattr(msg, "flags", 0))
        body = getattr(msg, "body", None) or ()

        with self._lock:
            if self._is_stale_datapath_locked(dpid, dp):
                self._ignored_stale_events.append(
                    (dpid, f"STALE_FLOW_STATS_REPLY_XID_{xid}")
                )
                return
            waiter = self._pending_flow_stats.get((dpid, xid))
            if waiter is None:
                self._ignored_stale_events.append(
                    (dpid, f"LATE_OR_UNKNOWN_FLOW_STATS_REPLY_XID_{xid}")
                )
                return
            if waiter.conn_epoch != self._connection_epochs.get(dpid, 0):
                self._ignored_stale_events.append(
                    (dpid, f"EPOCH_MISMATCH_FLOW_STATS_REPLY_XID_{xid}")
                )
                return
            waiter.raw_stats.extend(body)
            if (flags & more_flag) == 0:
                waiter.event.set()

    def handle_port_desc_reply(self, ev: Any) -> None:
        msg = getattr(ev, "msg", ev)
        dp = getattr(msg, "datapath", None)
        dpid = int(getattr(dp, "id", getattr(ev, "dpid", 0)))
        xid = int(getattr(msg, "xid", 0))
        ofproto = getattr(dp, "ofproto", None) if dp is not None else None
        more_flag = getattr(ofproto, "OFPMPF_REPLY_MORE", 0x0001)
        flags = int(getattr(msg, "flags", 0))
        body = getattr(msg, "body", None) or ()

        with self._lock:
            if self._is_stale_datapath_locked(dpid, dp):
                self._ignored_stale_events.append(
                    (dpid, f"STALE_PORT_DESC_REPLY_XID_{xid}")
                )
                return
            waiter = self._pending_port_desc.get((dpid, xid))
            if waiter is None:
                self._ignored_stale_events.append(
                    (dpid, f"LATE_OR_UNKNOWN_PORT_DESC_REPLY_XID_{xid}")
                )
                return
            if waiter.conn_epoch != self._connection_epochs.get(dpid, 0):
                self._ignored_stale_events.append(
                    (dpid, f"EPOCH_MISMATCH_PORT_DESC_REPLY_XID_{xid}")
                )
                return
            waiter.raw_ports.extend(body)
            if (flags & more_flag) == 0:
                waiter.event.set()

    def handle_error_msg(self, ev: Any) -> None:
        msg = getattr(ev, "msg", ev)
        dp = getattr(msg, "datapath", None)
        dpid = int(getattr(dp, "id", getattr(ev, "dpid", 0)))
        xid = int(getattr(msg, "xid", 0))
        err_type = getattr(msg, "type", "UNKNOWN")
        err_code = getattr(msg, "code", "UNKNOWN")
        err_str = f"OFP_ERROR(dpid={dpid},xid={xid},type={err_type},code={err_code})"

        with self._lock:
            if self._is_stale_datapath_locked(dpid, dp):
                self._ignored_stale_events.append(
                    (dpid, f"STALE_OFP_ERROR_XID_{xid}")
                )
                return
            curr_epoch = self._connection_epochs.get(dpid, 0)
            b_waiter = self._pending_barriers.get((dpid, xid))
            if b_waiter is not None and b_waiter.conn_epoch == curr_epoch:
                b_waiter.confirmed = False
                b_waiter.error_reason = err_str
                b_waiter.event.set()
                return

            fs_waiter = self._pending_flow_stats.get((dpid, xid))
            if fs_waiter is not None and fs_waiter.conn_epoch == curr_epoch:
                fs_waiter.error_reason = err_str
                fs_waiter.event.set()
                return

            pd_waiter = self._pending_port_desc.get((dpid, xid))
            if pd_waiter is not None and pd_waiter.conn_epoch == curr_epoch:
                pd_waiter.error_reason = err_str
                pd_waiter.event.set()
                return

            tracked_xids = {
                txid
                for epoch, txid in self._flowmod_xids_by_dpid.get(dpid, [])
                if epoch == curr_epoch
            }
            if xid in tracked_xids:
                self._recent_flowmod_errors[(dpid, curr_epoch, xid)] = err_str
            else:
                self._ignored_stale_events.append(
                    (dpid, f"LATE_OR_UNTRACKED_OFP_ERROR_XID_{xid}")
                )
