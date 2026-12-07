"""
Phase 15: Safety & Isolation Unit Tests for RyuOpenFlowDriver Test-Only Live Fault Hook.

Verifies that live F09-F12 fault instrumentation is strictly disabled by default,
cannot accidentally activate without BOTH explicit env vars, and auto-disarms after firing.
"""

from __future__ import annotations

import json
from pathlib import Path

from sdn.controller.topology_registry import TopologyRegistry
from sdn.flow_management.ryu_openflow_driver import RyuOpenFlowDriver
from sdn.flow_management.switch_driver import SwitchPhaseTag

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = REPO_ROOT / "configs" / "network" / "topology_bundle.json"
CSV_DIR = REPO_ROOT / "configs" / "network"


def test_p15_fault_hook_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("SDN_TEST_ONLY_FAULT_ENABLE", raising=False)
    monkeypatch.delenv("SDN_TEST_ONLY_FAULT_SPEC", raising=False)
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    drv = RyuOpenFlowDriver(topo)
    assert drv._test_only_fault_spec is None
    assert drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.PRIMARY_SOURCE_EDGE, flow_group_id="0x103") is None


def test_p15_fault_hook_requires_both_env_vars(monkeypatch) -> None:
    monkeypatch.delenv("SDN_TEST_ONLY_FAULT_ENABLE", raising=False)
    monkeypatch.setenv("SDN_TEST_ONLY_FAULT_SPEC", json.dumps({"fault_id": "F10", "fault_seed": 101}))
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    drv = RyuOpenFlowDriver(topo)
    assert drv._test_only_fault_spec is None


def test_p15_fault_hook_fires_once_and_auto_disarms(monkeypatch) -> None:
    monkeypatch.setenv("SDN_TEST_ONLY_FAULT_ENABLE", "1")
    monkeypatch.setenv(
        "SDN_TEST_ONLY_FAULT_SPEC",
        json.dumps({"fault_id": "F11", "fault_seed": 111, "target_dpid": 1, "target_flow_group_id": "0x104", "remaining_triggers": 1}),
    )
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    drv = RyuOpenFlowDriver(topo)
    # Does NOT trigger on 0x103 or BOOTSTRAP
    assert drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.PRIMARY_SOURCE_EDGE, flow_group_id="0x103") is None
    assert drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.BOOTSTRAP, flow_group_id="0x104") is None
    # Triggers ONCE on 0x104 PRIMARY_SOURCE_EDGE, then auto-disarms
    fired = drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.PRIMARY_SOURCE_EDGE, flow_group_id="0x104")
    assert fired is not None and fired["fault_id"] == "F11"
    assert drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.PRIMARY_SOURCE_EDGE, flow_group_id="0x104") is None
    assert len(drv.get_test_only_fault_log()) == 1


def test_p15_fault_hook_logs_fired_event(monkeypatch, caplog) -> None:
    monkeypatch.setenv("SDN_TEST_ONLY_FAULT_ENABLE", "1")
    monkeypatch.setenv("SDN_TEST_ONLY_FAULT_SPEC", json.dumps({"fault_id": "F10", "fault_seed": 7}))
    topo = TopologyRegistry.from_bundle_file(BUNDLE_PATH, csv_config_dir=CSV_DIR)
    drv = RyuOpenFlowDriver(topo)
    with caplog.at_level("WARNING"):
        fired = drv._consume_test_only_fault("FLOW_MOD", dpid=1, phase=SwitchPhaseTag.PRIMARY_SOURCE_EDGE, flow_group_id="0x103")
    assert fired is not None
    assert sum("TEST_ONLY_FAULT_FIRED" in m and '"fault_id": "F10"' in m for m in caplog.messages) == 1
