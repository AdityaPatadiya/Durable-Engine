"""Persist bounded dashboard batches and feed them through normal acceptance."""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from durable_engine.durable.models import Event, Pipeline, canonical
from durable_engine.durable.store import CapacityError, ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS file_runs(
 id TEXT PRIMARY KEY, metadata TEXT NOT NULL, started REAL NOT NULL, finished REAL,
 state TEXT NOT NULL, error TEXT, accepted INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS file_rows(
 run_id TEXT REFERENCES file_runs(id), position INTEGER NOT NULL, body TEXT,
 event_seq INTEGER UNIQUE REFERENCES events(seq), PRIMARY KEY(run_id,position));
CREATE INDEX IF NOT EXISTS file_active ON file_runs(state);
CREATE INDEX IF NOT EXISTS deliveries_event_seq ON deliveries(event_seq);
"""


def stage(journal: Journal, meta: dict[str, Any], rows: list[str], pipeline: Pipeline) -> None:
    with journal.transaction() as db:
        if db.execute("SELECT 1 FROM file_runs WHERE finished IS NULL").fetchone():
            raise ConflictError("A file run is already active")
        old = db.execute(
            "SELECT config FROM pipelines WHERE id=? ORDER BY revision DESC LIMIT 1", (pipeline.id,)
        ).fetchone()
        if old and json.loads(old[0])["description"] != pipeline.description:
            raise ConflictError("The file-fanout pipeline ID is already in use")
        journal._put_pipeline(db, pipeline)
        db.execute(
            "INSERT INTO file_runs(id,metadata,started,state) VALUES(?,?,?,'running')",
            (meta["id"], canonical(meta), time.time()),
        )
        db.executemany(
            "INSERT INTO file_rows(run_id,position,body) VALUES(?,?,?)",
            ((meta["id"], i, row) for i, row in enumerate(rows, 1)),
        )
        journal.audit(db, "file.staged", meta["id"], {"records": len(rows)})


def advance(journal: Journal, db: sqlite3.Connection) -> None:
    batch = db.execute("SELECT * FROM file_runs WHERE finished IS NULL LIMIT 1").fetchone()
    if not batch:
        return
    identifier = batch["id"]
    meta = json.loads(batch["metadata"])
    if batch["state"] == "running" and batch["accepted"] < meta["total_records"]:
        rows = db.execute(
            "SELECT * FROM file_rows WHERE run_id=? AND position>? ORDER BY position LIMIT ?",
            (identifier, batch["accepted"], min(50, meta["settings"]["batch_size"])),
        ).fetchall()
        for row in rows:
            db.execute("SAVEPOINT file_record")
            try:
                data = json.loads(row["body"])
                event = Event(
                    id=str(row["position"]),
                    type="file.record",
                    source="urn:file-run:" + identifier,
                    subject=str(data.get("id", "")),
                    data=data,
                )
                result = journal.accept_in(db, "file-fanout", event)
                db.execute(
                    "UPDATE file_rows SET event_seq=?,body=NULL WHERE run_id=? AND position=?",
                    (result["event_seq"], identifier, row["position"]),
                )
                db.execute(
                    "UPDATE file_runs SET accepted=? WHERE id=?", (row["position"], identifier)
                )
            except (ValueError, KeyError, TypeError) as exc:
                db.execute("ROLLBACK TO file_record")
                if not isinstance(exc, CapacityError):
                    db.execute(
                        "UPDATE file_runs SET state='draining',error=? WHERE id=?",
                        (str(exc)[:500], identifier),
                    )
                break
            finally:
                db.execute("RELEASE file_record")
        return
    if db.execute(
        """SELECT 1 FROM file_rows f JOIN deliveries d ON d.event_seq=f.event_seq
        WHERE f.run_id=? AND d.state IN ('pending','inflight','retry') LIMIT 1""",
        (identifier,),
    ).fetchone():
        return
    state = (
        "failed" if batch["error"] else "stopped" if batch["state"] == "stopping" else "completed"
    )
    db.execute(
        "UPDATE file_runs SET state=?,finished=? WHERE id=?", (state, time.time(), identifier)
    )
    db.execute("DELETE FROM file_rows WHERE run_id=? AND event_seq IS NULL", (identifier,))
    journal.audit(db, "file." + state, identifier, {"accepted": batch["accepted"]})


def failures(db: sqlite3.Connection, identifier: str) -> list[dict[str, Any]]:
    return [
        {
            "record_id": r["id"],
            "delivery_id": r["id"],
            "data": json.loads(r["body"])["data"],
            "error_metadata": {
                "sink": r["destination"],
                "error": r["error"],
                "attempts": r["attempts"],
            },
        }
        for r in db.execute(
            """SELECT e.body,d.* FROM file_rows f JOIN events e ON e.seq=f.event_seq
        JOIN deliveries d ON d.event_seq=e.seq WHERE f.run_id=?
        AND d.state IN ('failed','uncertain') LIMIT 500""",
            (identifier,),
        )
    ]


def counts(db: sqlite3.Connection, identifier: str) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for r in db.execute(
        """SELECT d.destination,d.state,count(*) n FROM file_rows f
        JOIN deliveries d ON d.event_seq=f.event_seq WHERE f.run_id=?
        GROUP BY d.destination,d.state""",
        (identifier,),
    ):
        result.setdefault(r["destination"], {})[r["state"]] = r["n"]
    return result
