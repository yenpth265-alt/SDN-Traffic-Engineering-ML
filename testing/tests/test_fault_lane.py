import json

from integration.orchestration.fault_lane import faultEnv
from testing.scripts.check_fault_lane import evaluate, main
import pytest


def batch(response, **rows):
    return {"response": response, "state_version": 3, "applied": rows.get("APPLIED", 0), "kept": rows.get("KEPT", 0), "rows": rows}


def ev(fault, batches, status="VERIFIED"):
    return {"fault_lane": {"fault_id": fault}, "control": {"status": status, "apply_results": batches}}


FIRED = '{"fault_id": "F10", "op": "FLOW_MOD"}'


def verdict(results):
    return {label: ok for label, ok, _ in results}


def test_f10_rollback_passes():
    r = evaluate(ev("F10", {"b1": batch("PARTIAL", APPLIED=3, ROLLED_BACK=1, KEPT=44)}), {}, FIRED)
    assert all(verdict(r).values())


def test_false_applied_fails():
    r = evaluate(ev("F10", {"b1": batch("APPLIED", APPLIED=3, FAILED=1)}), {}, FIRED)
    assert not verdict(r)["no APPLIED batch contains a failed/unknown row"]


def test_fault_not_fired_fails():
    r = evaluate(ev("F10", {"b1": batch("FAILED", FAILED=1, KEPT=47)}), {}, "")
    assert not verdict(r)["hook fired (TEST_ONLY_FAULT_FIRED in SDN log)"]


def test_all_applied_means_fault_had_no_effect():
    r = evaluate(ev("F12", {"b1": batch("APPLIED", APPLIED=4, KEPT=44)}), {}, '"fault_id": "F12"')
    assert not verdict(r)["at least one batch is not APPLIED because of the fault"]


def test_f11_needs_partial_batch():
    ok = evaluate(ev("F11", {"b1": batch("PARTIAL", APPLIED=2, FAILED=1, KEPT=45)}), {}, '"fault_id": "F11"')
    bad = evaluate(ev("F11", {"b1": batch("FAILED", FAILED=1, KEPT=47)}), {}, '"fault_id": "F11"')
    assert all(verdict(ok).values()) and not all(verdict(bad).values())


def test_readback_failure_fails():
    r = evaluate(ev("F09", {}, status="NOT_OBSERVED"), {}, '"fault_id": "F09"')
    assert not verdict(r)["control read-back VERIFIED (Data, routing version and SDN agree)"]


def test_main_exit_code(tmp_path, capsys):
    (tmp_path / "launcher_evidence.json").write_text(json.dumps(ev("F09", {"b": batch("PARTIAL", UNKNOWN=1, KEPT=47)})))
    (tmp_path / "fault_fired.log").write_text('TEST_ONLY_FAULT_FIRED {"fault_id": "F09"}')
    assert main(["x", str(tmp_path)]) == 0
    (tmp_path / "fault_fired.log").write_text("")
    assert main(["x", str(tmp_path)]) == 1


def test_fault_env_off_by_default():
    assert faultEnv({}) == {}


def test_fault_env_requires_both_and_valid_fault():
    spec = json.dumps({"fault_id": "F10"})
    assert faultEnv({"SDN_TEST_ONLY_FAULT_ENABLE": "1", "SDN_TEST_ONLY_FAULT_SPEC": spec})["SDN_TEST_ONLY_FAULT_SPEC"] == spec
    for env in ({"SDN_TEST_ONLY_FAULT_SPEC": spec}, {"SDN_TEST_ONLY_FAULT_ENABLE": "1"},
                {"SDN_TEST_ONLY_FAULT_ENABLE": "1", "SDN_TEST_ONLY_FAULT_SPEC": json.dumps({"fault_id": "F05"})},
                {"SDN_TEST_ONLY_FAULT_ENABLE": "1", "SDN_TEST_ONLY_FAULT_SPEC": "[1]"}):
        with pytest.raises(ValueError):
            faultEnv(env)
