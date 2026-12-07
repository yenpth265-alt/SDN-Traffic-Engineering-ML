"""Expected-vs-actual gate for the F09-F12 live fault lane.

Usage: python -m testing.scripts.check_fault_lane pilot_evidence
It replaces the acceptance gate, which a deliberate fault must not be judged by.
Complexity: O(b) over decision batches; memory O(b).
"""
import json
import sys
from pathlib import Path

SAFE_ROWS = {"APPLIED", "KEPT"}
BAD_ROWS = {"FAILED", "ROLLED_BACK", "UNKNOWN"}
# Row statuses accepted as the visible consequence of each fault (from sdn unit tests 04, 05, 09, 12)
EXPECTED_ROWS = {
    "F09": {"UNKNOWN", "ROLLED_BACK", "FAILED"},
    "F10": {"FAILED", "ROLLED_BACK"},
    "F11": {"FAILED", "ROLLED_BACK", "UNKNOWN"},
    "F12": {"ROLLED_BACK", "FAILED"},
}


def readJson(directory, name):
    path = Path(directory) / name
    return json.loads(path.read_text(encoding="utf-8-sig")) if path.is_file() else {}


def evaluate(evidence, status, fired):
    """Return a list of (label, ok, detail). Pure function, easy to test."""
    spec = evidence.get("fault_lane") or {}
    faultId = spec.get("fault_id")
    control = evidence.get("control") or {}
    batches = control.get("apply_results") or {}
    results = []

    def add(label, ok, detail=""):
        results.append((label, bool(ok), detail))

    add("fault lane declared in launcher evidence", faultId in EXPECTED_ROWS, f"fault_id={faultId}")
    add("hook fired (TEST_ONLY_FAULT_FIRED in SDN log)",
        faultId is not None and f'"fault_id": "{faultId}"' in fired, "")
    add("control read-back VERIFIED (Data, routing version and SDN agree)",
        control.get("status") == "VERIFIED",
        f"status={control.get('status')} failure_type={evidence.get('failure_type')}")
    falseApplied = [name for name, b in batches.items()
                    if b.get("response") == "APPLIED" and set(b.get("rows", {})) - SAFE_ROWS]
    add("no APPLIED batch contains a failed/unknown row", not falseApplied, ", ".join(falseApplied))
    nonApplied = {name: b for name, b in batches.items() if b.get("response") != "APPLIED" and set(b.get("rows", {})) & BAD_ROWS}
    add("at least one batch is not APPLIED because of the fault", bool(nonApplied),
        ", ".join(f"{n}:{b.get('response')}" for n, b in nonApplied.items()))
    seen = {s for b in nonApplied.values() for s in b.get("rows", {})} & BAD_ROWS
    if faultId == "F11":
        ok = any(b.get("response") == "PARTIAL" for b in batches.values())
        add("F11: a batch ends PARTIAL", ok, f"responses={sorted({b.get('response') for b in batches.values()})}")
    else:
        add(f"{faultId}: row status is one of {sorted(EXPECTED_ROWS.get(faultId, ()))}",
            bool(seen & EXPECTED_ROWS.get(faultId, set())), f"seen={sorted(seen)}")
    return results


def main(argv):
    directory = Path(argv[1])
    fired = (directory / "fault_fired.log").read_text(errors="replace") if (directory / "fault_fired.log").is_file() else ""
    evidence = readJson(directory, "launcher_evidence.json")
    status = readJson(directory, "execution_status.json")
    summary = readJson(directory, "sql_and_launcher_summary.json")
    results = evaluate(evidence, status, fired)
    for label, ok, detail in results:
        print(("PASS  " if ok else "FAIL  ") + label + (f"  [{detail}]" if detail else ""))
    pending = {k: status.get(k) for k in ("pending_decisions", "pending_apply", "pending_audit", "pending_ml",
                                          "network_delivery_pending")}
    print("INFO  data_status:", summary.get("data_status"), "| execution_status:", status.get("execution_status"),
          "| tick_status:", status.get("tick_status_counts"))
    print("INFO  pending:", pending)
    print("INFO  batches:", json.dumps((evidence.get("control") or {}).get("apply_results", {}), sort_keys=True)[:1500])
    failed = [label for label, ok, _ in results if not ok]
    print(f"-> {len(failed)} check(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
