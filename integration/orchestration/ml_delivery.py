"""Runner-side receipt checks for actually attempted ML messages (not unsent predictions)."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from urllib.error import HTTPError

from data.ingestion.online_models import ForecastBatch
from integration.orchestration.launch_checks import ack_count
from ml.common import require, stamp
from ml.inference.online import DataApiClient, DataApiError


def canonical_forecast(body):
    result = ForecastBatch.model_validate({key: body[key] for key in
        ("run_id", "forecast_batch_id", "snapshot_id", "rows")}).model_dump(mode="json")
    result["rows"].sort(key=lambda row: (row["flow_group_id"], row["forecast_start"]))
    return result


class MLReceiptClient(DataApiClient):
    """Freeze the outgoing payload and validate ACK before ML marks its journal delivered."""

    def bind(self, filename, run_id):
        self.receipts, self.run_id = Path(filename), run_id
        self.replay_journal = None
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS deliveries (
                kind TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL, ack TEXT,
                rejected_http INTEGER, absent_after_rejection INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(kind,id))""")

    def connect(self):
        db = sqlite3.connect(self.receipts)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def send(self, kind, message_id, payload, deliver, allowed):
        require(payload["run_id"] == self.run_id, "Foreign ML delivery")
        with closing(self.connect()) as db, db:
            old = db.execute("SELECT payload FROM deliveries WHERE kind=? AND id=?", (kind, message_id)).fetchone()
            if old:
                require(json.loads(old[0]) == payload, "ML delivery replay changed payload")
            else:
                db.execute("INSERT INTO deliveries(kind,id,payload) VALUES (?,?,?)",
                           (kind, message_id, json.dumps(payload, allow_nan=False)))
        try:
            reply = deliver()
        except DataApiError as exc:
            if kind == "forecast" and exc.status_code in (400, 409, 422):
                with closing(self.connect()) as db, db:
                    db.execute("UPDATE deliveries SET rejected_http=? WHERE kind=? AND id=?",
                               (exc.status_code, kind, message_id))
            raise
        ack_count(reply, "inserted", allowed)
        with closing(self.connect()) as db, db:
            db.execute("UPDATE deliveries SET ack=? WHERE kind=? AND id=?",
                       (json.dumps(reply, allow_nan=False), kind, message_id))
        return reply

    def post_forecast_batch(self, batch_payload):
        body = canonical_forecast(batch_payload)
        return self.send("forecast", body["forecast_batch_id"], body,
            lambda: super(MLReceiptClient, self).post_forecast_batch(batch_payload),
            {0, len(body["rows"])})

    def post_ml_event(self, run_id, event_id, event_type, detail, event_at_utc=None):
        observed = event_at_utc or stamp()
        body = {"run_id": run_id, "event_id": event_id, "event_type": event_type,
                "detail": detail, "event_at_utc": observed}
        return self.send("event", event_id, body,
            lambda: super(MLReceiptClient, self).post_ml_event(run_id, event_id, event_type, detail, observed),
            {0, 1})

    def pending(self):
        with closing(self.connect()) as db:
            return [{"kind": kind, "id": message_id}
                    for kind, message_id in db.execute("SELECT kind,id FROM deliveries WHERE ack IS NULL AND absent_after_rejection=0 ORDER BY rowid")]

    def reconcile(self, read_forecast):
        """Events replay exact bytes; forecast replay requires a matching READY read-back.

        Never publish a previously absent/expired forecast during drain.
        A forecast POST with unknown outcome remains explicit pending evidence.
        """
        with closing(self.connect()) as db:
            rows = db.execute("SELECT kind,id,payload,rejected_http FROM deliveries WHERE ack IS NULL AND absent_after_rejection=0 ORDER BY rowid").fetchall()
        for kind, message_id, raw, rejected_http in rows:
            body = json.loads(raw)
            if kind == "forecast":
                try:
                    ready = read_forecast(self.run_id, message_id)
                except RuntimeError as exc:
                    if (rejected_http is not None and isinstance(exc.__cause__, HTTPError)
                            and exc.__cause__.code == 404):
                        with closing(self.connect()) as db, db:
                            db.execute("UPDATE deliveries SET absent_after_rejection=1 WHERE kind=? AND id=?",
                                       (kind, message_id))
                    continue  # an ambiguous commit remains pending
                require(ready["status"] == "READY" and canonical_forecast(ready) == body,
                        "Forecast read-back mismatch")
                self.send("forecast", message_id, body,
                          lambda: super(MLReceiptClient, self).post_forecast_batch(body), {0})
            else:
                self.post_ml_event(body["run_id"], body["event_id"], body["event_type"],
                                   body["detail"], body["event_at_utc"])
            if self.replay_journal is not None:
                self.replay_journal.mark_delivered(self.base_url, kind, self.run_id, message_id)
        return self.pending()
