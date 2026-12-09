"""Restart a real Runner with a durable Apply journal in a disposable native lab."""

import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from integration.orchestration.readback import read_cursor
from integration.orchestration.run_manifest import require, write_new
from integration.orchestration.runner import exclusive_run


INTERRUPTED = 79


def decision_ids(run_id):
    with read_cursor() as cur:
        cur.execute("SELECT decision_batch_id FROM public.decision_batches WHERE run_id=%s ORDER BY 1", (run_id,))
        return [row["decision_batch_id"] for row in cur]


def run_originating_process(runner, state):
    post_apply = runner.optimizer.post_apply_request_to_sdn

    def interrupt_after_submit(*args, **kwargs):
        reply = post_apply(*args, **kwargs)
        journal = runner.optimizer.journal_path
        require(journal.is_file(), "No durable pending Apply before simulated crash")
        payload = args[0] if args else kwargs["apply_request"]
        write_new(state / "restart-submission.json", {
            "pid": os.getpid(), "batch_id": payload["decision_batch_id"],
            "journal_sha256": hashlib.sha256(journal.read_bytes()).hexdigest(),
            "response_status": reply.get("status"),
        })
        os._exit(INTERRUPTED)

    runner.optimizer.post_apply_request_to_sdn = interrupt_after_submit
    # The parent continues supervising the native services it owns.
    runner.check_processes = lambda: None
    try:
        with exclusive_run(state / "runner.lock"):
            runner.execute()
    except BaseException:
        import traceback
        traceback.print_exc()
        os._exit(1)
    os._exit(2)


def exercise(runner, state, manifest_path, directory, check, correlate):
    pid = os.fork()
    if pid == 0:
        run_originating_process(runner, state)
    deadline = time.monotonic() + 240
    reaped = False
    try:
        while True:
            result, status = os.waitpid(pid, os.WNOHANG)
            if result == pid:
                reaped = True
                require(os.waitstatus_to_exitcode(status) == INTERRUPTED, "Runner did not stop with pending Apply")
                break
            check()
            require(time.monotonic() < deadline, "No pending Apply within the restart probe window")
            time.sleep(.05)
    finally:
        if not reaped:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)

    journal = runner.optimizer.journal_path
    submitted = json.loads((state / "restart-submission.json").read_bytes())
    require(submitted["pid"] == pid and journal.is_file() and
            submitted["journal_sha256"] == hashlib.sha256(journal.read_bytes()).hexdigest(), "Pending journal changed")
    run_id = runner.run_info["run_id"]
    before = decision_ids(run_id)
    require(submitted["batch_id"] in before, "Originating decision missing in PostgreSQL")
    correlate()
    command = [sys.executable, "-m", "integration.orchestration.runner", str(manifest_path),
               "--profile", str(directory / "runtime.yaml"), "--reconcile-pending"]
    recovery = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
    output, _ = recovery.communicate(timeout=35)
    require(recovery.returncode == 0 and recovery.pid != pid, "Fresh Runner process did not drain pending Apply")
    result = json.loads(output.strip().splitlines()[-1])
    after = decision_ids(run_id)
    status = json.loads((state / "execution_status.json").read_bytes())
    require(result["run_id"] == run_id and result["recovery_state"] == "DRAINED" and not journal.exists()
            and after == before and not any(status.get(key) for key in ("pending_decisions", "pending_apply",
                        "pending_ml", "pending_audit", "network_delivery_pending")), "Restart invariants failed")
    with read_cursor() as cur:
        cur.execute("""SELECT response_status, response_state_version FROM public.decision_batches
                       WHERE run_id=%s AND decision_batch_id=%s""", (run_id, submitted["batch_id"]))
        confirmation = dict(cur.fetchone())
    require(confirmation["response_status"] is not None, "ApplyResult missing after native recovery")
    write_new(directory / "restart_pending_verdict.json", {
        "verdict": "PASS_LIVE", "run_id": run_id, "origin_pid": pid, "recovery_pid": recovery.pid,
        "submitted": submitted, "recovery": result, "decision_count_before": len(before),
        "decision_count_after": len(after), "apply_result": confirmation, "pending_after": False,
    })
