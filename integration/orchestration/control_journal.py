"""Runner-owned decision delivery evidence; producer wire contracts remain unchanged."""
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
from urllib.error import HTTPError
from urllib.parse import quote

from data.ingestion.management_api import ApplyResult, Decision
from integration.orchestration.launch_checks import ack_count
from ml.common import require, utc
from optimization.result_serializer import build_decision_wire_payload
from optimization.service_client import OptimizationServiceClient


def canonical_decision(body):
    value = Decision.model_validate(body).model_dump(mode="json")
    value["rows"].sort(key=lambda row: row["flow_group_id"])
    return value


def atomic_json(path, value):
    """Write a complete local checkpoint; never expose partially-written JSON."""
    path = Path(path)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


class DecisionJournal:
    """Freeze BEFORE POST, retain uncertain commits and never reissue an apply.

    The Data decision GET is authoritative for registration and ApplyResult ACK.
    A 404 is not proof that a timed-out POST cannot still commit.
    """
    def __init__(self, filename, run_id, data):
        self.filename, self.run_id, self.data = Path(filename), run_id, data
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS decisions (
                batch_id TEXT PRIMARY KEY, wire TEXT NOT NULL,
                ack TEXT, response TEXT, aborted_reason TEXT, rejected_http INTEGER)""")

    def connect(self):
        db = sqlite3.connect(self.filename)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def freeze(self, decision):
        wire = canonical_decision(decision)
        require(wire["run_id"] == self.run_id, "Foreign decision")
        batch = wire["decision_batch_id"]
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            require(not db.execute("SELECT 1 FROM decisions WHERE response IS NULL AND aborted_reason IS NULL AND batch_id!=?",
                                   (batch,)).fetchone(), "Unresolved decision blocks new batch")
            old = db.execute("SELECT wire FROM decisions WHERE batch_id=?", (batch,)).fetchone()
            if old:
                require(json.loads(old[0]) == wire, "Decision replay changed frozen payload")
                raise ValueError("Decision already frozen; reconcile by ID, do not submit again")
            else:
                db.execute("INSERT INTO decisions(batch_id,wire) VALUES (?,?)",
                           (batch, json.dumps(wire, allow_nan=False)))
        return wire

    def abort_unsent(self, batch, reason):
        with closing(self.connect()) as db, db:
            db.execute("UPDATE decisions SET aborted_reason=? WHERE batch_id=? AND ack IS NULL",
                       (reason, batch))

    def reject_response(self, batch, code):
        with closing(self.connect()) as db, db:
            db.execute("UPDATE decisions SET rejected_http=? WHERE batch_id=? AND ack IS NULL", (code, batch))

    def acknowledge(self, batch, reply):
        ack_count(reply, "inserted", {0, 1})
        if "decision_batch_id" in reply:
            require(reply["decision_batch_id"] == batch, "Decision ACK ID mismatch")
        with closing(self.connect()) as db, db:
            require(db.execute("SELECT 1 FROM decisions WHERE batch_id=?", (batch,)).fetchone(),
                    "Unknown local decision")
            db.execute("UPDATE decisions SET ack=COALESCE(ack,?) WHERE batch_id=?",
                       (json.dumps(reply, allow_nan=False), batch))

    def pending(self):
        with closing(self.connect()) as db:
            return [row[0] for row in db.execute("SELECT batch_id FROM decisions WHERE response IS NULL AND aborted_reason IS NULL ORDER BY rowid")]

    def reconcile(self, replay_ack):
        """GET original ID; replay a decision only after its exact commit is confirmed."""
        resolved = []
        with closing(self.connect()) as db:
            rows = db.execute("SELECT batch_id,wire,ack,rejected_http FROM decisions WHERE response IS NULL AND aborted_reason IS NULL ORDER BY rowid").fetchall()
        for batch, raw, ack, rejected_http in rows:
            wire = json.loads(raw)
            path = "/v1/runs/" + quote(self.run_id, safe="") + "/decisions/" + quote(batch, safe="")
            try:
                actual = self.data("GET", path)
            except HTTPError as exc:
                if exc.code == 404:
                    if rejected_http is not None:
                        # A definitive transaction rejection plus absent read-back
                        # is different from an ambiguous connection timeout.
                        self.abort_unsent(batch, f"HTTP_{rejected_http}_NOT_REGISTERED")
                        resolved.append({"decision_batch_id": batch, "tick_id": wire["tick_id"],
                                         "disposition": "REJECTED", "http_status": rejected_http})
                    continue
                raise
            require(canonical_decision(actual["request_payload"]) == wire, "Decision read-back changed frozen payload")
            if ack is None:
                # Existing, identical request: safe idempotent replay, even after deadline.
                reply = replay_ack(wire)
                ack_count(reply, "inserted", {0})
                self.acknowledge(batch, reply)
            if actual.get("response_payload") is None:
                continue
            response = ApplyResult.model_validate(actual["response_payload"]).model_dump(mode="json")
            require(response["run_id"] == self.run_id and response["decision_batch_id"] == batch
                    and len(response["rows"]) == len(wire["rows"])
                    and {r["flow_group_id"] for r in response["rows"]} == {r["flow_group_id"] for r in wire["rows"]},
                    "ApplyResult read-back context/coverage mismatch")
            if all(r["old_path_id"] == r["proposed_path_id"] for r in wire["rows"]):
                require(response["response_state_version"] == wire["expected_state_version"] and
                        all(r["status"] == "KEPT" for r in response["rows"]) and
                        {r["flow_group_id"]: r["actual_path_id"] for r in response["rows"]} ==
                        {r["flow_group_id"]: r["old_path_id"] for r in wire["rows"]}, "No-op changed routing")
            with closing(self.connect()) as db, db:
                db.execute("UPDATE decisions SET response=? WHERE batch_id=?",
                           (json.dumps(response, allow_nan=False), batch))
            resolved.append({"decision_batch_id": batch, "tick_id": wire["tick_id"],
                             "snapshot_id": wire["snapshot_id"], "forecast_batch_id": wire["forecast_batch_id"],
                             "response_status": response["response_status"],
                             "state_version": response["response_state_version"]})
        return resolved

    def export_acks(self, filename):
        """Compatibility artifact for the native SQL verifier; actual ACKs only."""
        path = Path(filename)
        tmp = path.with_name(path.name + ".tmp")
        with closing(self.connect()) as db, tmp.open("w", encoding="utf-8") as stream:
            for wire, ack in db.execute("SELECT wire,ack FROM decisions WHERE ack IS NOT NULL ORDER BY rowid"):
                stream.write(json.dumps({"decision": json.loads(wire), "ack": json.loads(ack)}, allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)


class JournaledOptimizationClient(OptimizationServiceClient):
    """Runner adapter: validate ACK, enforce remaining deadline, reconcile by ID."""
    decision_journal = None
    trace = None
    clock = staticmethod(lambda: datetime.now(timezone.utc))

    def _traced(self, stage, detail, action):
        started = time.monotonic()
        if self.trace:
            self.trace(stage, {**detail, "state": "STARTED"})
        try:
            reply = action()
        except BaseException as exc:
            if self.trace:
                self.trace(stage, {**detail, "state": "ERROR", "error_type": type(exc).__name__,
                                   "elapsed_ms": round((time.monotonic() - started) * 1000, 3)})
            raise
        if self.trace:
            self.trace(stage, {**detail, "state": "RETURNED", "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
                               **{k: reply[k] for k in ("inserted", "status", "state_version") if k in reply}})
        return reply

    def post_decision_batch_to_data(self, decision_batch, endpoint_path="/v1/optimization/decisions"):
        wire = build_decision_wire_payload(decision_batch)
        batch = wire["decision_batch_id"]
        require(self.clock() < utc(wire["apply_deadline_utc"]), "Decision deadline expired before POST")
        self.decision_journal.freeze(wire)
        if self.clock() >= utc(wire["apply_deadline_utc"]):
            self.decision_journal.abort_unsent(batch, "DEADLINE_BEFORE_POST")
            raise TimeoutError("Decision deadline expired before POST")
        def deliver():
            # An ambiguous commit is reconciled by GET, never by blindly retrying.
            try:
                reply = super(JournaledOptimizationClient, self).post_decision_batch_to_data(decision_batch, endpoint_path)
            except RuntimeError as exc:
                if isinstance(exc.__cause__, HTTPError) and exc.__cause__.code in (400, 409, 422):
                    self.decision_journal.reject_response(batch, exc.__cause__.code)
                raise
            self.decision_journal.acknowledge(batch, reply)
            return reply
        return self._traced("DECISION_DATA_ACK", {"decision_batch_id": batch}, deliver)

    def post_apply_request_to_sdn(self, apply_request, endpoint_path=None, status_endpoint=None):
        # The base client has already frozen the apply journal. Do not submit if
        # the Data ACK consumed the deadline. Retain it for reconciliation.
        require(self.clock() < utc(apply_request["apply_deadline_utc"]), "Apply deadline expired before POST")
        return self._traced("APPLY", {"decision_batch_id": apply_request["decision_batch_id"]},
            lambda: super(JournaledOptimizationClient, self).post_apply_request_to_sdn(
                apply_request, endpoint_path, status_endpoint))

    def poll_apply_status(self, decision_batch_id, status_endpoint=None, run_id=None):
        return self._traced("VERIFY_APPLY_STATUS", {"decision_batch_id": decision_batch_id},
            lambda: super(JournaledOptimizationClient, self).poll_apply_status(
                decision_batch_id, status_endpoint, run_id))

    def reconcile_decisions(self):
        return self.decision_journal.reconcile(
            lambda wire: super(JournaledOptimizationClient, self).post_decision_batch_to_data(wire))
