"""Opt-in fault lane: forward the SDN test-only fault hook (F09-F12) from the Runner environment.

The hook itself lives in sdn/flow_management/ryu_openflow_driver.py and needs BOTH variables.
Acceptance runs never set them, so this returns nothing there.
"""
import json

LIVE_FAULTS = ("F09", "F10", "F11", "F12")


def faultEnv(environ):
    """Return the two SDN hook variables, or {} when the lane is off. Time O(len(spec))."""
    enabled = environ.get("SDN_TEST_ONLY_FAULT_ENABLE", "").strip()
    raw = environ.get("SDN_TEST_ONLY_FAULT_SPEC", "").strip()
    if not enabled and not raw:
        return {}
    if enabled != "1" or not raw:
        raise ValueError("Fault lane needs SDN_TEST_ONLY_FAULT_ENABLE=1 and SDN_TEST_ONLY_FAULT_SPEC together")
    spec = json.loads(raw)
    if not isinstance(spec, dict) or spec.get("fault_id") not in LIVE_FAULTS:
        raise ValueError("Fault spec must be a JSON object with fault_id in " + ", ".join(LIVE_FAULTS))
    return {"SDN_TEST_ONLY_FAULT_ENABLE": "1", "SDN_TEST_ONLY_FAULT_SPEC": raw}
