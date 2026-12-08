import json

import pytest

from integration.orchestration.runtime_fault import runtimeFault
from testing.scripts.check_fault_lane import evaluateRuntime


def env(spec):
    return {"RUNNER_TEST_ONLY_FAULT_ENABLE": "1", "RUNNER_TEST_ONLY_FAULT_SPEC": json.dumps(spec)}


def test_off_by_default():
    assert runtimeFault({}) == {}


def test_valid_specs():
    assert runtimeFault(env({"fault_id": "F05", "forecast_timeout_ms": 1})) == {"fault_id": "F05", "forecast_timeout_ms": 1}
    assert runtimeFault(env({"fault_id": "F08", "deadline_ms": 20}))["deadline_ms"] == 20


@pytest.mark.parametrize("spec", [
    {"fault_id": "F05"}, {"fault_id": "F05", "forecast_timeout_ms": 0}, {"fault_id": "F05", "forecast_timeout_ms": 300},
    {"fault_id": "F05", "forecast_timeout_ms": True}, {"fault_id": "F08", "deadline_ms": 200},
    {"fault_id": "F08", "forecast_timeout_ms": 5}, {"fault_id": "F10", "deadline_ms": 5},
    {"fault_id": "F05", "forecast_timeout_ms": 5, "extra": 1}, [1]])
def test_invalid_specs_rejected(spec):
    with pytest.raises(ValueError):
        runtimeFault(env(spec))


def test_enable_and_spec_must_come_together():
    with pytest.raises(ValueError):
        runtimeFault({"RUNNER_TEST_ONLY_FAULT_ENABLE": "1"})
    with pytest.raises(ValueError):
        runtimeFault({"RUNNER_TEST_ONLY_FAULT_SPEC": "{}"})


OK = {"execution_status": "FINALIZED", "tick_status_counts": {"SKIPPED_FORECAST": 300, "KEPT": 0}}


def labels(results):
    return {label: ok for label, ok, _ in results}


def test_f05_pass_and_fail():
    ev = {"runtime_fault": {"fault_id": "F05"}, "control": {"apply_results": {}}}
    assert all(labels(evaluateRuntime(ev, OK, {"data_status": "ok"}, [])).values())
    noSkip = {**OK, "tick_status_counts": {"KEPT": 300}}
    assert not all(labels(evaluateRuntime(ev, noSkip, {"data_status": "ok"}, [])).values())
    applied = {"runtime_fault": {"fault_id": "F05"}, "control": {"apply_results": {"b": {"response": "APPLIED", "applied": 2, "rows": {"APPLIED": 2}}}}}
    assert not all(labels(evaluateRuntime(applied, OK, {"data_status": "ok"}, [])).values())


def test_f08_needs_records_and_clean_finish():
    ev = {"runtime_fault": {"fault_id": "F08"}, "control": {"apply_results": {}}}
    assert all(labels(evaluateRuntime(ev, {"execution_status": "FINALIZED"}, {"data_status": "ok"}, [{"status": "KEPT"}])).values())
    assert not all(labels(evaluateRuntime(ev, {"execution_status": "FINALIZED"}, {"data_status": "ok"}, [])).values())
    assert not all(labels(evaluateRuntime(ev, {"execution_status": "FAILED"}, {"data_status": "ok"}, [{"status": "KEPT"}])).values())
