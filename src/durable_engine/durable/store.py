"""SQLite acceptance journal, leased work queue, immutable payloads and audit trail.

Every mutation is a short IMMEDIATE transaction. No network operation runs under
the database lock. SQLite's file locks coordinate separate worker processes.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from durable_engine.durable.models import Destination, Event, Pipeline, canonical, digest, render


class ConflictError(ValueError):
    """An immutable identity was reused with different content."""


class CapacityError(ValueError):
    """Acceptance would exceed the configured backlog bound."""


SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS pipelines(
 id TEXT NOT NULL, revision INTEGER NOT NULL, config TEXT NOT NULL,
 created REAL NOT NULL, PRIMARY KEY(id,revision));
CREATE TABLE IF NOT EXISTS events(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT UNIQUE NOT NULL,
 pipeline TEXT NOT NULL, revision INTEGER NOT NULL, source TEXT NOT NULL,
 event_id TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
 body_hash TEXT NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS deliveries(
 id TEXT PRIMARY KEY, event_seq INTEGER NOT NULL REFERENCES events(seq),
 pipeline TEXT NOT NULL, destination TEXT NOT NULL, config TEXT NOT NULL,
 subject TEXT NOT NULL, payload BLOB NOT NULL, payload_hash TEXT NOT NULL,
 content_type TEXT NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 cycle_attempts INTEGER NOT NULL DEFAULT 0, replay_count INTEGER NOT NULL DEFAULT 0,
 available REAL NOT NULL, lease_until REAL, lease_token TEXT, owner TEXT,
 sending INTEGER NOT NULL DEFAULT 0, ambiguous INTEGER NOT NULL DEFAULT 0, error TEXT, receipt TEXT,
 created REAL NOT NULL, updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS ready ON deliveries(state,available,event_seq);
CREATE INDEX IF NOT EXISTS ordering_key ON deliveries(pipeline,destination,subject,event_seq,state);
CREATE TABLE IF NOT EXISTS attempts(
 delivery_id TEXT NOT NULL REFERENCES deliveries(id), number INTEGER NOT NULL,
 started REAL NOT NULL, finished REAL, outcome TEXT, error TEXT,
 PRIMARY KEY(delivery_id,number));
CREATE TABLE IF NOT EXISTS gates(
 pipeline TEXT NOT NULL, destination TEXT NOT NULL, next_slot REAL NOT NULL,
 cooldown REAL NOT NULL DEFAULT 0, PRIMARY KEY(pipeline,destination));
CREATE TABLE IF NOT EXISTS audit(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, action TEXT NOT NULL,
 entity TEXT NOT NULL, details TEXT NOT NULL, previous TEXT NOT NULL, hash TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS audit_entity ON audit(entity,seq);
CREATE TABLE IF NOT EXISTS workers(id TEXT PRIMARY KEY, heartbeat REAL NOT NULL);
CREATE TABLE IF NOT EXISTS file_offsets(
 identity TEXT PRIMARY KEY, offset INTEGER NOT NULL, updated REAL NOT NULL);
"""


def safe_journal_mode(version: tuple[int, ...] = sqlite3.sqlite_version_info) -> str:
    """Avoid SQLite's WAL-reset race on runtimes without a known upstream fix.

    https://sqlite.org/wal.html#the_wal_reset_bug
    Distribution backports with unchanged version strings conservatively use DELETE.
    """
    patched = (
        version >= (3, 51, 3)
        or (version[:2] == (3, 44) and version >= (3, 44, 6))
        or (version[:2] == (3, 50) and version >= (3, 50, 7))
    )
    return "WAL" if patched else "DELETE"


class Journal:
    def __init__(self, directory: Path | str, max_pending: int = 100_000):
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "journal.sqlite3"
        existed = self.path.exists()
        self.max_pending = max_pending
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.path, timeout=15, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        current_mode = self.db.execute("PRAGMA journal_mode").fetchone()[0].upper()
        if current_mode == "WAL" and safe_journal_mode() != "WAL":
            self.db.close()
            raise RuntimeError(
                "This WAL workspace requires a patched SQLite runtime; use matching worker runtimes"
            )
        versions = []
        if self.db.execute("SELECT name FROM sqlite_master WHERE name='schema_version'").fetchone():
            versions = [row[0] for row in self.db.execute("SELECT version FROM schema_version")]
        if versions not in ([], [1], [2]):
            self.db.close()
            raise RuntimeError(f"Unsupported journal schema: {versions}")
        # Persist the first choice. A newer host worker must not promote an older
        # container's rollback-mode journal to WAL while that container is using it.
        try:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("CREATE TABLE IF NOT EXISTS storage_mode(mode TEXT PRIMARY KEY)")
                row = self.db.execute("SELECT mode FROM storage_mode").fetchone()
                mode = row[0] if row else (current_mode if existed else safe_journal_mode())
                if mode not in {"WAL", "DELETE"} or (
                    mode == "WAL" and safe_journal_mode() != "WAL"
                ):
                    raise RuntimeError("Incompatible journal mode; use a patched SQLite runtime")
                self.db.execute("INSERT OR IGNORE INTO storage_mode VALUES(?)", (mode,))
        except BaseException:
            self.db.close()
            raise
        self.mode = mode
        self.db.execute("PRAGMA journal_mode=" + self.mode)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA busy_timeout=15000")
        self.db.executescript(SCHEMA)
        with self.transaction() as db:
            columns = {row[1] for row in db.execute("PRAGMA table_info(deliveries)")}
            if "ambiguous" not in columns:
                db.execute("ALTER TABLE deliveries ADD COLUMN ambiguous INTEGER NOT NULL DEFAULT 0")
                # Preserve uncertainty from a pre-v2 interrupted/retrying send.
                db.execute(
                    "UPDATE deliveries SET ambiguous=1 WHERE attempts>0 "
                    "AND state IN ('retry','inflight','uncertain')"
                )
                db.execute(
                    "UPDATE deliveries SET ambiguous=1,state='uncertain' WHERE state='failed' "
                    "AND sending=1 AND json_extract(config,'$.kind')!='mock'"
                )
            db.execute("DELETE FROM schema_version")
            db.execute("INSERT INTO schema_version VALUES(2)")
            if versions == [1]:
                self.audit(db, "journal.migrated", "schema", {"from": 1, "to": 2})

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.db
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise

    def close(self) -> None:
        with self.lock:
            self.db.close()

    @staticmethod
    def audit(db: sqlite3.Connection, action: str, entity: str, details: dict[str, Any]) -> None:
        at = time.time()
        previous_row = db.execute("SELECT hash FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
        previous = previous_row[0] if previous_row else "0" * 64
        body = canonical(details)
        value = digest(canonical([at, action, entity, body, previous]))
        db.execute(
            "INSERT INTO audit(at,action,entity,details,previous,hash) VALUES(?,?,?,?,?,?)",
            (at, action, entity, body, previous, value),
        )

    def put_pipeline(self, pipeline: Pipeline) -> dict[str, Any]:
        if pipeline.id in {"internal", "file-fanout"}:
            raise ValueError("This pipeline ID is reserved by the engine")
        if any(d.kind == "application" for d in pipeline.destinations):
            raise ValueError("Application deliveries are reserved for the workflow worker")
        with self.transaction() as db:
            return self._put_pipeline(db, pipeline)

    def _put_pipeline(self, db: sqlite3.Connection, pipeline: Pipeline) -> dict[str, Any]:
        config = canonical(pipeline.model_dump(mode="json"))
        old = db.execute(
            "SELECT revision,config FROM pipelines WHERE id=? ORDER BY revision DESC LIMIT 1",
            (pipeline.id,),
        ).fetchone()
        if old and (json.loads(old["config"])["destinations"][0]["kind"] == "application") != (
            pipeline.destinations[0].kind == "application"
        ):
            raise ConflictError("Reserved application pipeline identity")
        if old and old["config"] == config:
            return {"revision": old["revision"], **pipeline.model_dump(mode="json")}
        revision = old["revision"] + 1 if old else 1
        db.execute(
            "INSERT INTO pipelines VALUES(?,?,?,?)",
            (pipeline.id, revision, config, time.time()),
        )
        self.audit(
            db,
            "pipeline.revised",
            pipeline.id,
            {"revision": revision, "config_hash": digest(config)},
        )
        return {"revision": revision, **pipeline.model_dump(mode="json")}

    def pipelines(self) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.db.execute(
                "SELECT p.* FROM pipelines p JOIN (SELECT id,MAX(revision) r FROM pipelines "
                "GROUP BY id) latest "
                "ON p.id=latest.id AND p.revision=latest.r "
                "WHERE json_extract(p.config,'$.destinations[0].kind')!='application' ORDER BY p.id"
            ).fetchall()
        return [{**json.loads(row["config"]), "revision": row["revision"]} for row in rows]

    def accept(
        self, pipeline_id: str, event: Event, checkpoint: tuple[str, int] | None = None
    ) -> dict[str, Any]:
        with self.transaction() as db:
            return self.accept_in(db, pipeline_id, event, checkpoint)

    def accept_in(
        self,
        db: sqlite3.Connection,
        pipeline_id: str,
        event: Event,
        checkpoint: tuple[str, int] | None = None,
        *,
        application: bool = False,
        parent: str = "",
        case_id: str = "",
    ) -> dict[str, Any]:
        """Enqueue work in the transaction that produced it."""
        body = canonical(event.model_dump(mode="json", exclude_none=True))
        event_key = digest(canonical([pipeline_id, event.source, event.id]))
        now = time.time()
        existing = db.execute("SELECT * FROM events WHERE event_key=?", (event_key,)).fetchone()
        if existing:
            if existing["body_hash"] != digest(body):
                raise ConflictError("This source/event ID already exists with different content")
            if checkpoint:
                self._checkpoint(db, checkpoint, now)
            return self._acceptance(db, existing["seq"], True)
        row = db.execute(
            "SELECT * FROM pipelines WHERE id=? ORDER BY revision DESC LIMIT 1", (pipeline_id,)
        ).fetchone()
        if not row:
            raise KeyError("Pipeline not found")
        pipeline = Pipeline.model_validate_json(row["config"])
        if any(d.kind == "application" for d in pipeline.destinations) and not application:
            raise ValueError("Internal destinations cannot accept public events")
        if not pipeline.enabled:
            raise ConflictError("Pipeline is paused for new events")
        destinations = [
            d
            for d in pipeline.destinations
            if (not d.event_types or event.type in d.event_types)
            and (
                d.when is None
                or d.when.matches({"data": event.data, "event": event.model_dump(mode="json")})
            )
        ]
        pending = db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE state IN "
            "('pending','retry','inflight','uncertain','failed')"
        ).fetchone()[0]
        if pending + len(destinations) > self.max_pending:
            raise CapacityError(
                "Delivery backlog is full; retry acceptance later with the same event ID"
            )
        # Render before any inserts: one invalid destination rejects the whole event.
        rendered = [(destination, *render(event, destination, now)) for destination in destinations]
        cursor = db.execute(
            "INSERT INTO "
            "events(event_key,pipeline,revision,source,event_id,subject,body,body_hash,created)"
            " "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (
                event_key,
                pipeline_id,
                row["revision"],
                event.source,
                event.id,
                event.subject,
                body,
                digest(body),
                now,
            ),
        )
        seq = cursor.lastrowid
        assert seq is not None
        for destination, payload, content_type in rendered:
            delivery_id = digest(canonical([event_key, destination.name]))
            db.execute(
                "INSERT INTO "
                "deliveries(id,event_seq,pipeline,destination,config,subject,payload,payload_hash,"
                "content_type,state,available,created,updated) "
                "VALUES(?,?,?,?,?,?,?,?,?,'pending',?,?,?)",
                (
                    delivery_id,
                    seq,
                    pipeline_id,
                    destination.name,
                    canonical(destination.model_dump()),
                    event.subject,
                    payload,
                    digest(payload),
                    content_type,
                    now,
                    now,
                    now,
                ),
            )
            db.execute(
                "INSERT OR IGNORE INTO gates VALUES(?,?,0,0)", (pipeline_id, destination.name)
            )
        self.audit(
            db,
            "event.accepted",
            event_key,
            {
                "pipeline": pipeline_id,
                "revision": row["revision"],
                "body_hash": digest(body),
                "deliveries": [
                    {"id": digest(canonical([event_key, d.name])), "payload_hash": digest(p)}
                    for d, p, _ in rendered
                ],
            },
        )
        if checkpoint:
            self._checkpoint(db, checkpoint, now)
        from durable_engine.business.store import enqueue_triggers

        if not application:
            enqueue_triggers(
                db,
                pipeline_id,
                seq,
                event.model_dump(mode="json", exclude_none=True),
                parent=parent,
                case_id=case_id,
            )
        return self._acceptance(db, seq, False)

    @staticmethod
    def _checkpoint(db: sqlite3.Connection, checkpoint: tuple[str, int], now: float) -> None:
        db.execute(
            "INSERT INTO file_offsets VALUES(?,?,?) ON CONFLICT(identity) DO UPDATE "
            "SET offset=MAX(offset,excluded.offset),updated=excluded.updated",
            (*checkpoint, now),
        )

    @staticmethod
    def _acceptance(db: sqlite3.Connection, seq: int, duplicate: bool) -> dict[str, Any]:
        return {
            "event_seq": seq,
            "duplicate": duplicate,
            "durable": True,
            "deliveries": [
                {"id": row["id"], "destination": row["destination"], "state": row["state"]}
                for row in db.execute(
                    "SELECT id,destination,state FROM deliveries WHERE event_seq=?", (seq,)
                )
            ],
        }

    def file_offset(self, identity: str) -> int:
        with self.lock:
            row = self.db.execute(
                "SELECT offset FROM file_offsets WHERE identity=?", (identity,)
            ).fetchone()
            return row[0] if row else 0

    def _recover(self, db: sqlite3.Connection, now: float) -> None:
        for row in db.execute(
            "SELECT * FROM deliveries WHERE state='inflight' AND lease_until<?", (now,)
        ).fetchall():
            config = Destination.model_validate_json(row["config"])
            state = "retry" if not row["sending"] or config.safe_to_repeat else "uncertain"
            if state == "retry" and row["cycle_attempts"] >= config.max_attempts:
                state = "uncertain" if row["sending"] or row["ambiguous"] else "failed"
            error = (
                "Worker lease expired after send began"
                if row["sending"]
                else "Worker lease expired before send"
            )
            db.execute(
                "UPDATE deliveries SET "
                "state=?,available=?,updated=?,error=?,ambiguous=MAX(ambiguous,sending),"
                "lease_token=NULL,owner=NULL,lease_until=NULL"
                " "
                "WHERE id=?",
                (state, now, now, error, row["id"]),
            )
            db.execute(
                "UPDATE attempts SET finished=?,outcome=?,error=? WHERE delivery_id=? AND number=?",
                (now, state, error, row["id"], row["attempts"]),
            )
            self.audit(
                db, "delivery.recovered", row["id"], {"state": state, "attempt": row["attempts"]}
            )

            self._record_result(db, row["id"], state)

    @staticmethod
    def _record_result(db: sqlite3.Connection, identifier: str, state: str) -> None:
        if (
            state in {"failed", "uncertain", "succeeded"}
            and db.execute("SELECT 1 FROM sqlite_master WHERE name='delivery_results'").fetchone()
        ):
            from durable_engine.business.events import delivery_result

            delivery_result(db, identifier)

    def claim(self, owner: str, now: float | None = None) -> dict[str, Any] | None:
        now = time.time() if now is None else now
        with self.transaction() as db:
            self._recover(db, now)
            # SQL excludes blocked ordering keys and gates before LIMIT, preventing starvation.
            candidates = db.execute(
                """
                SELECT d.*, json_extract(e.body,'$.traceparent') traceparent,
                    (SELECT COUNT(*) FROM deliveries busy
                    WHERE busy.pipeline=d.pipeline AND busy.destination=d.destination
                    AND busy.state='inflight') active_count
                FROM deliveries d JOIN events e ON e.seq=d.event_seq JOIN gates g
                ON d.pipeline=g.pipeline AND d.destination=g.destination
                WHERE d.state IN ('pending','retry') AND d.available<=?
                AND g.next_slot<=? AND g.cooldown<=?
                AND (SELECT COUNT(*) FROM deliveries i WHERE i.pipeline=d.pipeline
                     AND i.destination=d.destination AND i.state='inflight')
                     < json_extract(d.config,'$.concurrency')
                AND (json_extract(d.config,'$.ordered')=0 OR NOT EXISTS(
                    SELECT 1 FROM deliveries older WHERE older.pipeline=d.pipeline
                    AND older.destination=d.destination AND older.subject=d.subject
                    AND older.event_seq<d.event_seq AND older.state!='succeeded'))
                ORDER BY active_count,d.available,d.event_seq,d.id LIMIT 1
            """,
                (now, now, now),
            ).fetchone()
            if not candidates:
                return None
            row = dict(candidates)
            config = Destination.model_validate_json(row["config"])
            token = uuid.uuid4().hex
            lease = now + max(30, config.timeout_seconds * 3 + 5)
            db.execute(
                "UPDATE deliveries SET "
                "state='inflight',attempts=attempts+1,cycle_attempts=cycle_attempts+1,"
                "lease_token=?,lease_until=?,owner=?,sending=0,updated=? WHERE id=?",
                (token, lease, owner, now, row["id"]),
            )
            db.execute(
                "UPDATE gates SET next_slot=? WHERE pipeline=? AND destination=?",
                (now + 1 / config.rate_per_second, row["pipeline"], row["destination"]),
            )
            db.execute(
                "INSERT INTO attempts(delivery_id,number,started) VALUES(?,?,?)",
                (row["id"], row["attempts"] + 1, now),
            )
            row.update(
                lease_token=token,
                lease_until=lease,
                attempts=row["attempts"] + 1,
                cycle_attempts=row["cycle_attempts"] + 1,
                state="inflight",
            )
            self.audit(
                db, "delivery.claimed", row["id"], {"attempt": row["attempts"], "owner": owner}
            )
            return row

    def mark_sending(self, delivery: dict[str, Any]) -> bool:
        with self.transaction() as db:
            return (
                db.execute(
                    "UPDATE deliveries SET sending=1 WHERE id=? AND lease_token=? AND "
                    "state='inflight' "
                    "AND lease_until>=?",
                    (delivery["id"], delivery["lease_token"], time.time()),
                ).rowcount
                == 1
            )

    def finish(
        self,
        delivery: dict[str, Any],
        state: str,
        error: str = "",
        receipt: dict[str, Any] | None = None,
        retry_after: float = 0,
        ambiguous: bool = False,
    ) -> bool:
        if state not in {"succeeded", "retry", "failed", "uncertain"}:
            raise ValueError("Invalid completion state")
        now = time.time()
        config = Destination.model_validate_json(delivery["config"])
        delay = min(300, config.retry_base_seconds * 2 ** min(delivery["cycle_attempts"] - 1, 12))
        with self.transaction() as db:
            current = db.execute(
                "SELECT ambiguous FROM deliveries WHERE id=? AND lease_token=? "
                "AND state='inflight' AND lease_until>=?",
                (delivery["id"], delivery["lease_token"], now),
            ).fetchone()
            if not current:
                return False
            unresolved = bool(current["ambiguous"] or ambiguous or state == "uncertain")
            if state == "retry" and delivery["cycle_attempts"] >= config.max_attempts:
                state = "uncertain" if unresolved else "failed"
            if state == "failed" and unresolved:
                state = "uncertain"
            updated = db.execute(
                "UPDATE deliveries SET "
                "state=?,error=?,receipt=?,available=?,updated=?,ambiguous=?,lease_token=NULL,"
                "owner=NULL,lease_until=NULL WHERE id=? AND lease_token=? AND state='inflight' "
                "AND lease_until>=?",
                (
                    state,
                    error[:2000],
                    canonical(receipt) if receipt else None,
                    now + max(delay, retry_after) if state == "retry" else now,
                    now,
                    int(unresolved and state != "succeeded"),
                    delivery["id"],
                    delivery["lease_token"],
                    now,
                ),
            ).rowcount
            if not updated:
                return False  # A stale worker cannot overwrite a newer lease.
            db.execute(
                "UPDATE attempts SET finished=?,outcome=?,error=? WHERE delivery_id=? AND number=?",
                (now, state, error[:2000], delivery["id"], delivery["attempts"]),
            )
            if retry_after:
                db.execute(
                    "UPDATE gates SET cooldown=MAX(cooldown,?) WHERE pipeline=? AND destination=?",
                    (now + min(retry_after, 3600), delivery["pipeline"], delivery["destination"]),
                )
            self.audit(
                db,
                "delivery." + state,
                delivery["id"],
                {
                    "attempt": delivery["attempts"],
                    "error": error[:2000],
                    "receipt": receipt,
                    "ambiguous": unresolved and state != "succeeded",
                },
            )
            self._record_result(db, delivery["id"], state)
            return True

    def replay(self, delivery_id: str, reason: str, force: bool = False) -> dict[str, Any]:
        if not reason.strip():
            raise ValueError("An operator reason is required")
        with self.transaction() as db:
            self.replay_in(db, delivery_id, reason, force)
        return self.delivery(delivery_id)

    def replay_in(self, db: sqlite3.Connection, delivery_id: str, reason: str, force: bool) -> None:
        from durable_engine.business.execution import reopen

        reopen(db, delivery_id)
        row = db.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
        if not row:
            raise KeyError("Delivery not found")
        if row["state"] not in {"failed", "uncertain"}:
            raise ConflictError("Only failed or uncertain deliveries can be replayed")
        if row["state"] == "uncertain" and not force:
            raise ConflictError(
                "Outcome is uncertain: inspect the receiver; force=true explicitly accepts "
                "duplicate risk"
            )
        now = time.time()
        db.execute(
            "UPDATE deliveries SET state='pending',available=?,updated=?,cycle_attempts=0,"
            "replay_count=replay_count+1,sending=0 WHERE id=?",
            (now, now, delivery_id),
        )
        self.audit(
            db,
            "delivery.replayed",
            delivery_id,
            {"reason": reason[:1000], "force": force, "from": row["state"]},
        )

    def delivery(self, delivery_id: str) -> dict[str, Any]:
        with self.lock:
            row = self.db.execute(
                "SELECT d.*,e.body event FROM deliveries d JOIN events e ON e.seq=d.event_seq "
                "WHERE d.id=?",
                (delivery_id,),
            ).fetchone()
            if not row:
                raise KeyError("Delivery not found")
            result = self.public(row)
            result["event"] = json.loads(row["event"])
            result["payload_preview"] = bytes(row["payload"]).decode("utf-8", errors="replace")[
                :10000
            ]
            result["history"] = [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM attempts WHERE delivery_id=? ORDER BY number", (delivery_id,)
                )
            ]
            result["timeline"] = [
                {**dict(item), "details": json.loads(item["details"])}
                for item in self.db.execute(
                    "SELECT seq,at,action,details FROM (SELECT seq,at,action,details "
                    "FROM audit WHERE entity=? ORDER BY seq DESC LIMIT 100) ORDER BY seq",
                    (delivery_id,),
                )
            ]
            return result

    def resolve(
        self, delivery_id: str, decision: str, reason: str, evidence: str
    ) -> dict[str, Any]:
        """Record an operator's external investigation, never invent a receiver ACK."""
        if decision not in {"committed", "not_applied"}:
            raise ValueError("Decision must be committed or not_applied")
        if not reason.strip() or not evidence.strip():
            raise ValueError("A reason and receiver evidence reference are required")
        now = time.time()
        with self.transaction() as db:
            row = db.execute("SELECT state FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
            if not row:
                raise KeyError("Delivery not found")
            if row["state"] != "uncertain":
                raise ConflictError("Only an uncertain outcome can be manually reconciled")
            from durable_engine.business.execution import reopen

            reopen(db, delivery_id)
            receipt = canonical(
                {
                    "level": "operator_assertion",
                    "decision": decision,
                    "reason": reason[:1000],
                    "evidence": evidence[:2000],
                }
            )
            db.execute(
                "UPDATE deliveries SET state=?,receipt=?,updated=?,available=?,"
                "cycle_attempts=0,ambiguous=0 "
                "WHERE id=?",
                (
                    "succeeded" if decision == "committed" else "pending",
                    receipt,
                    now,
                    now,
                    delivery_id,
                ),
            )
            self.audit(db, "delivery.resolved", delivery_id, json.loads(receipt))
            if decision == "committed":
                self._record_result(db, delivery_id, "succeeded")
        return self.delivery(delivery_id)

    @staticmethod
    def public(row: sqlite3.Row) -> dict[str, Any]:
        result = {
            key: row[key]
            for key in row.keys()  # noqa: SIM118
            if key not in {"payload", "lease_token", "event"}
        }
        result["config"] = json.loads(result["config"])
        result["receipt"] = json.loads(result["receipt"]) if result["receipt"] else None
        return result

    def deliveries(self, state: str = "", limit: int = 100, after: int = 0) -> list[dict[str, Any]]:
        # Cursor is rowid, stable across state changes. API clients can poll from zero.
        with self.lock:
            rows = self.db.execute(
                "SELECT rowid cursor,* FROM deliveries WHERE rowid>? AND (?='' OR state=?) "
                "ORDER BY rowid LIMIT ?",
                (after, state, state, min(max(limit, 1), 500)),
            ).fetchall()
            return [self.public(row) for row in rows]

    def heartbeat(self, worker_id: str) -> None:
        with self.transaction() as db:
            db.execute(
                "INSERT INTO workers VALUES(?,?) ON CONFLICT(id) DO UPDATE SET "
                "heartbeat=excluded.heartbeat",
                (worker_id, time.time()),
            )

    def summary(self) -> dict[str, Any]:
        with self.lock:
            counts = {
                r[0]: r[1]
                for r in self.db.execute("SELECT state,COUNT(*) FROM deliveries GROUP BY state")
            }
            count = self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            workers = [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM workers WHERE heartbeat>?", (time.time() - 15,)
                )
            ]
            oldest = self.db.execute(
                "SELECT MIN(created) FROM deliveries WHERE state IN ('pending','retry')"
            ).fetchone()[0]
        return {
            "events": count,
            "deliveries": counts,
            "workers": workers,
            "oldest_pending_seconds": max(0, time.time() - oldest) if oldest else 0,
            "max_pending": self.max_pending,
            "storage": f"SQLite {sqlite3.sqlite_version} / {self.mode} / synchronous=FULL",
            "guarantee": (
                "Durable acceptance; destination-dependent delivery; uncertain outcomes retained"
            ),
        }

    def verify(self) -> dict[str, Any]:
        """Read one WAL snapshot so concurrent workers cannot create false mismatches."""
        errors: list[str] = []
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN")
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                errors.append(integrity)
            if db.execute("PRAGMA foreign_key_check").fetchone():
                errors.append("Foreign key inconsistency")
            previous = "0" * 64
            n = 0
            accepted: dict[str, str] = {}
            event_hashes: dict[str, str] = {}
            pipeline_hashes: dict[tuple[str, int], str] = {}
            for row in db.execute("SELECT * FROM audit ORDER BY seq"):
                value = digest(
                    canonical([row["at"], row["action"], row["entity"], row["details"], previous])
                )
                if row["previous"] != previous or row["hash"] != value:
                    errors.append(f"Audit chain mismatch at {row['seq']}")
                previous = row["hash"]
                n += 1
                try:
                    details = json.loads(row["details"])
                    if row["action"] == "event.accepted":
                        event_hashes[row["entity"]] = details["body_hash"]
                        for delivery in details["deliveries"]:
                            accepted[delivery["id"]] = delivery["payload_hash"]
                    elif row["action"] == "pipeline.revised":
                        pipeline_hashes[(row["entity"], details["revision"])] = details[
                            "config_hash"
                        ]
                except (ValueError, TypeError, KeyError):
                    errors.append(f"Invalid audit details at {row['seq']}")
            configs: dict[tuple[str, int], dict[str, Any]] = {}
            for row in db.execute("SELECT * FROM pipelines"):
                key = (row["id"], row["revision"])
                if digest(row["config"]) != pipeline_hashes.get(key):
                    errors.append(f"Pipeline revision hash mismatch: {key}")
                try:
                    configs[key] = {d["name"]: d for d in json.loads(row["config"])["destinations"]}
                except (ValueError, TypeError, KeyError):
                    errors.append(f"Invalid pipeline configuration: {key}")
            seen: set[str] = set()
            for row in db.execute(
                "SELECT d.*, e.revision FROM deliveries d JOIN events e ON e.seq=d.event_seq"
            ):
                seen.add(row["id"])
                if (
                    digest(bytes(row["payload"])) != row["payload_hash"]
                    or accepted.get(row["id"]) != row["payload_hash"]
                ):
                    errors.append(f"Payload hash mismatch: {row['id']}")
                expected_config = configs.get((row["pipeline"], row["revision"]), {}).get(
                    row["destination"]
                )
                if expected_config is None or canonical(
                    Destination.model_validate(expected_config).model_dump(mode="json")
                ) != canonical(
                    Destination.model_validate_json(row["config"]).model_dump(mode="json")
                ):
                    errors.append(f"Delivery configuration mismatch: {row['id']}")
            if seen != set(accepted):
                errors.append("Accepted delivery identities do not match stored deliveries")
            for row in db.execute("SELECT seq,event_key,body,body_hash FROM events"):
                if (
                    digest(row["body"]) != row["body_hash"]
                    or event_hashes.get(row["event_key"]) != row["body_hash"]
                ):
                    errors.append(f"Event hash mismatch: {row['seq']}")
            db.rollback()
        finally:
            db.close()
        return {
            "ok": not errors,
            "errors": errors[:100],
            "audit_entries": n,
            "head": previous,
            "scope": (
                "Local integrity check; not independently anchored "
                "or proof against full-database rewriting"
            ),
        }
