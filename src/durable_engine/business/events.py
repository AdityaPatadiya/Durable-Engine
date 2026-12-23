"""Transactional business events, causal links and independently recoverable routes."""

from __future__ import annotations

import fnmatch
import json
import sqlite3
import time
import uuid
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from durable_engine.business.models import SLUG
from durable_engine.durable.models import Event, canonical, digest
from durable_engine.durable.rules import Condition, bind, bounded_json
from durable_engine.durable.store import CapacityError, ConflictError, Journal

if TYPE_CHECKING:
    from durable_engine.business.store import BusinessStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS event_subscriptions(id TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS event_outbox(
 id TEXT PRIMARY KEY, type TEXT NOT NULL, source TEXT NOT NULL, body TEXT NOT NULL,
 case_id TEXT NOT NULL, run_id TEXT NOT NULL, step TEXT NOT NULL, created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS event_cases ON event_outbox(case_id,created);
CREATE TABLE IF NOT EXISTS event_relationships(
 event_id TEXT PRIMARY KEY REFERENCES event_outbox(id), parent TEXT NOT NULL, path TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS event_children ON event_relationships(parent);
CREATE TABLE IF NOT EXISTS run_causes(
 run_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, path TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS run_origins ON run_causes(event_id);
CREATE TABLE IF NOT EXISTS event_routes(
 id TEXT PRIMARY KEY,event_id TEXT NOT NULL REFERENCES event_outbox(id), config TEXT NOT NULL,
 state TEXT NOT NULL, result TEXT NOT NULL DEFAULT '{}', error TEXT NOT NULL DEFAULT '',
 available REAL NOT NULL, updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS route_events ON event_routes(event_id);
CREATE INDEX IF NOT EXISTS queued_routes ON event_routes(state,available);
CREATE TABLE IF NOT EXISTS workflow_deliveries(
 delivery_id TEXT PRIMARY KEY REFERENCES deliveries(id), run_id TEXT NOT NULL,step TEXT NOT NULL,
 event_id TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS step_deliveries ON workflow_deliveries(run_id,step);
CREATE INDEX IF NOT EXISTS event_jobs ON workflow_deliveries(event_id);
CREATE TABLE IF NOT EXISTS delivery_results(
 delivery_id TEXT PRIMARY KEY REFERENCES deliveries(id), state TEXT NOT NULL, result TEXT NOT NULL,
 updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS workflow_timers(
 run_id TEXT NOT NULL,step TEXT NOT NULL,kind TEXT NOT NULL,due REAL NOT NULL, state TEXT NOT NULL,
 result TEXT,PRIMARY KEY(run_id,step));
CREATE TABLE IF NOT EXISTS child_runs(
 run_id TEXT NOT NULL,step TEXT NOT NULL,child TEXT UNIQUE NOT NULL, PRIMARY KEY(run_id,step));
CREATE TABLE IF NOT EXISTS compensation_tasks(
 run_id TEXT NOT NULL,step TEXT NOT NULL,source_step TEXT NOT NULL,state TEXT NOT NULL,
 PRIMARY KEY(run_id,step));
CREATE TABLE IF NOT EXISTS verification_profiles(id TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS request_profiles(request_id TEXT PRIMARY KEY,body TEXT NOT NULL);
"""


class Subscription(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    source: str = Field(default="internal", pattern=SLUG)
    pattern: str = Field(min_length=1, max_length=200)
    kind: Literal["pipeline", "workflow"]
    target: str = Field(pattern=SLUG)
    when: Condition | None = None
    inputs: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True


def lineage(db: sqlite3.Connection, parent: str = "", run: str = "") -> list[str]:
    if run:
        row = db.execute("SELECT path FROM run_causes WHERE run_id=?", (run,)).fetchone()
    else:
        row = db.execute(
            "SELECT path FROM event_relationships WHERE event_id=?", (parent,)
        ).fetchone()
    return json.loads(row[0]) if row else []


def extend(path: list[str], node: str) -> list[str]:
    if node in path or len(path) >= 16:
        raise ConflictError("Event cycle or depth limit at " + node)
    return [*path, node]


def emit(
    db: sqlite3.Connection,
    kind: str,
    data: dict[str, Any],
    case: str = "",
    run: str = "",
    step: str = "",
    *,
    parent: str = "",
    source: str = "internal",
    identifier: str = "",
    envelope: dict[str, Any] | None = None,
) -> str:
    key = identifier or uuid.uuid4().hex
    path = lineage(db, parent, run if not parent else "")
    if run and not parent:
        row = db.execute("SELECT event_id FROM run_causes WHERE run_id=?", (run,)).fetchone()
        parent = row[0] if row else ""
    if source != "internal":
        path = extend(path, "pipeline:" + source)
    event = envelope or Event(
        id=key, type=kind, source="urn:durable:business", subject=case, data=data
    ).model_dump(mode="json", exclude_none=True)
    now = time.time()
    db.execute(
        "INSERT INTO event_outbox VALUES(?,?,?,?,?,?,?,?)",
        (key, kind, source, canonical(event), case, run, step, now),
    )
    db.execute("INSERT INTO event_relationships VALUES(?,?,?)", (key, parent, canonical(path)))
    context = {"event": event, "data": data, "input": data}
    subscriptions = [json.loads(r[0]) for r in db.execute("SELECT body FROM event_subscriptions")]
    if source == "internal":
        for row in db.execute(
            "SELECT body FROM definitions d WHERE kind='workflow' AND revision=(SELECT "
            "MAX(revision) FROM definitions WHERE id=d.id AND kind=d.kind)"
        ):
            workflow = json.loads(row[0])
            trigger = workflow.get("trigger")
            if (
                workflow["enabled"]
                and trigger
                and trigger["pipeline"] == "internal"
                and any(fnmatch.fnmatchcase(kind, p) for p in trigger["event_types"])
            ):
                subscriptions.append(
                    {
                        "source": "internal",
                        "pattern": "*",
                        "kind": "workflow",
                        "target": workflow["id"],
                        "when": trigger.get("when"),
                        "enabled": True,
                        "id": "trigger:" + workflow["id"],
                    }
                )
    for sub in subscriptions:
        if (
            not sub["enabled"]
            or sub["source"] != source
            or not fnmatch.fnmatchcase(kind, sub["pattern"])
        ):
            continue
        if sub.get("when") and not Condition.model_validate(sub["when"]).matches(context):
            continue
        # A native trigger and a subscription to the same target must not duplicate an effect.
        route = digest(canonical([key, sub["kind"], sub["target"]]))
        if sub["kind"] + ":" + sub["target"] in path or len(path) >= 16:
            db.execute(
                "INSERT OR IGNORE INTO "
                "event_routes(id,event_id,config,state,error,available,updated) "
                "VALUES(?,?,?,'blocked','Cycle or depth limit',?,?)",
                (route, key, canonical(sub), now, now),
            )
            continue
        db.execute(
            "INSERT OR IGNORE INTO event_routes(id,event_id,config,state,available,updated) "
            "VALUES(?,?,?,'pending',?,?)",
            (route, key, canonical(sub), now, now),
        )
    return key


def delivery_result(db: sqlite3.Connection, identifier: str) -> None:
    from durable_engine.business.store import timeline

    row = db.execute(
        "SELECT d.*,w.run_id,w.step,w.event_id FROM deliveries d LEFT JOIN "
        "workflow_deliveries w ON w.delivery_id=d.id WHERE d.id=?",
        (identifier,),
    ).fetchone()
    receipt = json.loads(row["receipt"] or "{}")
    result = (
        receipt.get("output", receipt)
        if json.loads(row["config"])["kind"] == "application"
        else receipt
    )
    db.execute(
        "INSERT OR REPLACE INTO delivery_results VALUES(?,?,?,?)",
        (identifier, row["state"], canonical(result), time.time()),
    )
    parent = row["event_id"] or "ingress:" + str(row["event_seq"])
    origin = db.execute("SELECT case_id FROM event_outbox WHERE id=?", (parent,)).fetchone()
    if not origin:
        return
    data = {
        "delivery_id": identifier,
        "destination": row["destination"],
        "attempts": row["attempts"],
        "state": row["state"],
        "error": row["error"] or "",
    }
    name = "delivery." + row["state"]
    emit(db, name, data, origin[0], row["run_id"] or "", row["step"] or "", parent=parent)
    if origin[0]:
        timeline(db, origin[0], name, data)


def save_subscription(store: BusinessStore, body: dict[str, Any], actor: str) -> dict[str, Any]:
    from durable_engine.business.store import definition

    sub = Subscription.model_validate(body)
    config = sub.model_dump(mode="json")
    with store.journal.transaction() as db:
        if sub.kind == "workflow":
            definition(db, "workflow", sub.target)
        else:
            target = db.execute(
                "SELECT config FROM pipelines WHERE id=? ORDER BY revision DESC LIMIT 1",
                (sub.target,),
            ).fetchone()
            if (
                not target
                or sub.target == sub.source
                or json.loads(target[0])["destinations"][0]["kind"] == "application"
            ):
                raise ValueError("Choose a different public destination pipeline")
        db.execute(
            "INSERT OR REPLACE INTO event_subscriptions VALUES(?,?)",
            (sub.id, bounded_json(config, 65536)),
        )
        Journal.audit(db, "subscription.saved", sub.id, {"actor": actor, "config": config})
    return config


def dispatch(store: BusinessStore, db: sqlite3.Connection) -> None:
    from durable_engine.business.store import definition, start_run, timeline

    for row in db.execute(
        "SELECT r.*,e.body,e.case_id,e.source FROM event_routes r JOIN event_outbox e ON "
        "e.id=r.event_id WHERE state='pending' AND available<=? ORDER BY available LIMIT 32",
        (time.time(),),
    ).fetchall():
        sub = json.loads(row["config"])
        event = json.loads(row["body"])
        target = sub["target"]
        key = row["event_id"]
        db.execute("SAVEPOINT routing")
        state, error, delay = "dispatched", "", 0
        result: dict[str, Any] = {}
        try:
            ctx = {"data": event["data"], "input": event["data"], "event": event}
            payload = bind(sub["inputs"], ctx) if sub.get("inputs") else event["data"]
            if sub["kind"] == "workflow":
                result = start_run(
                    db,
                    definition(db, "workflow", target),
                    payload,
                    key,
                    "subscription",
                    row["case_id"] or None,
                    event,
                    parent=key,
                )
                if not row["case_id"]:
                    db.execute(
                        "UPDATE event_outbox SET case_id=? WHERE id=? AND case_id=''",
                        (result["case_id"], key),
                    )
            else:
                routed = Event(
                    id=row["id"],
                    source="urn:durable:subscription",
                    subject=event.get("subject", ""),
                    type=event["type"],
                    data=payload,
                )
                result = store.journal.accept_in(
                    db, target, routed, parent=key, case_id=row["case_id"]
                )
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            db.execute("ROLLBACK TO routing")
            state, error = "failed", str(exc)[:500]
            if isinstance(exc, CapacityError):
                state, delay = "pending", 2
        finally:
            db.execute("RELEASE routing")
        db.execute(
            "UPDATE event_routes SET state=?,result=?,error=?,available=?,updated=? WHERE id=?",
            (state, canonical(result), error, time.time() + delay, time.time(), row["id"]),
        )
        if row["case_id"] and state != "pending":
            timeline(
                db,
                row["case_id"],
                "route." + state,
                {"event_id": key, "target": target, "result": result, "error": error},
            )


def history(db: sqlite3.Connection, case: str = "") -> list[dict[str, Any]]:
    rows = db.execute(
        "SELECT e.*,r.parent,r.path FROM event_outbox e JOIN event_relationships r ON "
        "e.id=r.event_id WHERE (?='' OR case_id=?) ORDER BY e.rowid DESC LIMIT 100",
        (case, case),
    ).fetchall()
    return [
        {
            **dict(row),
            "body": json.loads(row["body"]),
            "path": json.loads(row["path"]),
            "routes": [
                {
                    **dict(route),
                    "config": json.loads(route["config"]),
                    "result": json.loads(route["result"]),
                }
                for route in db.execute("SELECT * FROM event_routes WHERE event_id=?", (row["id"],))
            ],
        }
        for row in rows
    ]
