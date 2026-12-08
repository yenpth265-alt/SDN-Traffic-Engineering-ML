"""Opt-in Runner fault lane (F05 forecast timeout, F08 simulated solver timeout).

Logic: the pinned profile forbids editing timing values, so the lane overrides exactly one
value in the running process AFTER the plan and its hashes were validated. F08 also
simulates a timeout with no incumbent whenever the planner invokes the solver. The lane is
off unless RUNNER_TEST_ONLY_FAULT_ENABLE=1 and a spec are both present. Complexity: O(1).
"""
import json

# fault_id -> (setting name, min, max); bounds keep the lane inside a harmless test range
LIMITS = {"F05": ("forecast_timeout_ms", 1, 50), "F08": ("deadline_ms", 1, 100)}


def runtimeFault(environ):
    enabled = environ.get("RUNNER_TEST_ONLY_FAULT_ENABLE", "").strip()
    raw = environ.get("RUNNER_TEST_ONLY_FAULT_SPEC", "").strip()
    if not enabled and not raw:
        return {}
    if enabled != "1" or not raw:
        raise ValueError("Runner fault lane needs RUNNER_TEST_ONLY_FAULT_ENABLE=1 and a spec together")
    spec = json.loads(raw)
    if not isinstance(spec, dict) or spec.get("fault_id") not in LIMITS:
        raise ValueError("Runner fault lane supports only F05 and F08")
    name, low, high = LIMITS[spec["fault_id"]]
    value = spec.get(name)
    if set(spec) != {"fault_id", name} or isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"{spec['fault_id']} needs exactly {{fault_id, {name}}} with integer {name} in {low}..{high}")
    return {"fault_id": spec["fault_id"], name: value}
