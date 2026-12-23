"""Advance orchestration in short transactions. Only the delivery worker calls applications."""

from __future__ import annotations

import json
import sqlite3
import time
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator

from durable_engine.business import events
from durable_engine.business.connectors import prepare
from durable_engine.business.store import definition, start_run, timeline
from durable_engine.durable.models import Destination, Event, Pipeline, canonical, digest
from durable_engine.durable.rules import bind, bounded_json
from durable_engine.durable.store import ConflictError, Journal

if TYPE_CHECKING:
    from durable_engine.business.store import BusinessStore


def queue_action(
    store: BusinessStore,
    db: sqlite3.Connection,
    connection: dict[str, Any],
    request: dict[str, Any],
    key: str,
    max_attempts: int = 3,
) -> dict[str, Any]:
    pipeline = Pipeline(
        id="action-" + digest(connection["id"])[:24],
        name=connection["name"],
        destinations=[
            Destination(
                name=connection["id"],
                kind="application",
                format="raw",
                idempotency="key" if request["safe"] else "none",
                timeout_seconds=connection["timeout_seconds"],
                max_attempts=max_attempts,
                retry_base_seconds=0.25,
            )
        ],
    )
    store.journal._put_pipeline(db, pipeline)
    event = Event(
        id=key,
        source="urn:durable:action",
        type="application.action",
        data={"connection": connection, "request": request, "key": key},
    )
    return store.journal.accept_in(db, pipeline.id, event, application=True)


def convert(kind: str, value: Any) -> Any:
    if kind == "boolean":
        if str(value).lower() not in {"true", "false", "0", "1"}:
            raise ValueError("Expected a boolean")
        return str(value).lower() in {"true", "1"}
    if kind == "integer":
        if isinstance(value, float) and not value.is_integer():
            raise ValueError("Cannot convert a fraction to an integer")
        return int(value)
    if kind == "number":
        return float(value)
    if kind == "json":
        return json.loads(value)
    if kind == "string":
        return str(value)
    return {"upper": str(value).upper(), "lower": str(value).lower(), "strip": str(value).strip()}[
        kind
    ]


def advance(
    store: BusinessStore,
    db: sqlite3.Connection,
    row: sqlite3.Row,
    node: dict[str, Any],
    ctx: dict[str, Any],
) -> None:
    from durable_engine.business.verification import verify

    run, step, case = row["run_id"], row["id"], row["case_id"]
    kind = node["kind"]
    key = digest(run + ":" + step)
    data = bind(node["inputs"], ctx)
    now = time.time()
    output: Any = None
    state = ""
    if kind in {"action", "compensation", "fanout"}:
        if kind == "fanout":
            parent = events.emit(
                db, "fanout.requested", {"pipeline": node["pipeline"]}, case, run, step
            )
            result = store.journal.accept_in(
                db,
                node["pipeline"],
                Event(
                    id=key,
                    source="urn:durable:workflow",
                    type=node["event_type"],
                    subject=case,
                    data=data,
                ),
                parent=parent,
                case_id=case,
            )
            event_id = "ingress:" + str(result["event_seq"])
            if not result["deliveries"]:
                raise ValueError("No destinations match this event")
        else:
            connection = json.loads(row["connection"])
            request = (
                json.loads(row["request"])
                if row["request"]
                else prepare(connection, node["operation"], data)
            )
            result = queue_action(store, db, connection, request, key, node["max_attempts"])
            db.execute(
                "UPDATE workflow_steps SET request=? WHERE run_id=? AND id=?",
                (bounded_json(request), run, step),
            )
            if kind == "compensation":
                db.execute(
                    "INSERT OR IGNORE INTO compensation_tasks VALUES(?,?,?,'queued')",
                    (run, step, node["on_failure"]),
                )
            event_id = events.emit(
                db,
                kind + ".queued",
                {"connection": node["connection"], "operation": node["operation"]},
                case,
                run,
                step,
            )
        for d in result["deliveries"]:
            db.execute(
                "INSERT INTO workflow_deliveries VALUES(?,?,?,?)", (d["id"], run, step, event_id)
            )
        state = "waiting_delivery"
        timeline(
            db,
            case,
            kind + ".queued",
            {"run_id": run, "step": step, "deliveries": result["deliveries"]},
        )
    elif kind == "trigger":
        output = ctx["input"]
    elif kind == "join":
        output = {dep: ctx["steps"][dep] for dep in node["depends_on"]}
    elif kind == "publish":
        output = {
            "event_id": events.emit(db, node["event_type"], data, case, run, step),
            "type": node["event_type"],
        }
        timeline(db, case, "event.published", output)
    elif kind == "transform":
        for field, mode in node["transforms"].items():
            data[field] = convert(mode, data[field])
        output = data
    elif kind == "verification":
        reference = str(bind(node.get("reference", ""), ctx))
        report = verify(
            db, json.loads(row["connection"]), data, ctx["case"]["partner_id"], reference
        )
        if not report["valid"]:
            raise ValueError(", ".join(report["errors"]))
        output = {"fields": data, "validation": report}
    elif kind in {"wait", "callback"}:
        state = "waiting_timer" if kind == "wait" else "waiting_callback"
        due = now + node["seconds"]
        db.execute(
            "INSERT OR REPLACE INTO workflow_timers VALUES(?,?,?,?,'waiting',NULL)",
            (run, step, kind, due),
        )
        detail = {"run_id": run, "step": step, "due": due}
        if kind == "callback":
            detail["path"] = f"/v1/business/runs/{run}/steps/{step}/callback"
        timeline(db, case, kind + ".scheduled", detail)
        events.emit(db, kind + ".scheduled", detail, case, run, step)
    elif kind == "subworkflow":
        parent = events.emit(
            db, "workflow.child_requested", {"workflow": node["workflow"]}, case, run, step
        )
        child = start_run(
            db,
            definition(db, "workflow", node["workflow"]),
            data,
            key,
            "workflow",
            case,
            parent=parent,
        )
        db.execute("INSERT INTO child_runs VALUES(?,?,?)", (run, step, child["id"]))
        state = "waiting_child"
    else:
        raise ValueError("Unrecognized step kind")
    if state:
        db.execute(
            "UPDATE workflow_steps SET state=?,updated=? WHERE run_id=? AND id=?",
            (state, now, run, step),
        )
        store.refresh(db, run)
    else:
        store.finish_in(db, row, "completed", output)


def resume(store: BusinessStore, db: sqlite3.Connection) -> None:
    now = time.time()
    for row in db.execute(
        """SELECT s.*,t.due FROM workflow_steps s JOIN workflow_timers t
        ON t.run_id=s.run_id AND t.step=s.id WHERE t.state='waiting' AND t.due<=? LIMIT 100""",
        (now,),
    ).fetchall():
        expired = row["kind"] == "callback"
        db.execute(
            "UPDATE workflow_timers SET state=? WHERE run_id=? AND step=?",
            ("expired" if expired else "elapsed", row["run_id"], row["id"]),
        )
        store.finish_in(
            db,
            row,
            "failed" if expired else "completed",
            {"due": row["due"]},
            "Callback deadline expired" if expired else "",
        )
    for row in db.execute("""SELECT s.*,c.child,r.state AS child_state FROM child_runs c
        JOIN workflow_steps s ON c.run_id=s.run_id AND c.step=s.id
        JOIN workflow_runs r ON c.child=r.id
        WHERE s.state='waiting_child' AND r.state IN ('completed','rejected')
        LIMIT 100""").fetchall():
        output = {"run_id": row["child"], "steps": store.context(db, row["child"])["steps"]}
        try:
            bounded_json(output)
            store.finish_in(db, row, row["child_state"], output)
        except ValueError as exc:
            store.finish_in(db, row, "failed", None, str(exc))
    for row in db.execute("""SELECT s.* FROM workflow_steps s WHERE s.state='waiting_delivery'
        AND NOT EXISTS(SELECT 1 FROM workflow_deliveries w JOIN deliveries d ON d.id=w.delivery_id
        WHERE w.run_id=s.run_id AND w.step=s.id AND d.state IN ('pending','inflight','retry'))
        LIMIT 100""").fetchall():
        items = db.execute(
            """SELECT d.destination,d.attempts,d.state,d.error,r.result FROM workflow_deliveries w
            JOIN deliveries d ON d.id=w.delivery_id JOIN delivery_results r ON r.delivery_id=d.id
            WHERE w.run_id=? AND w.step=?""",
            (row["run_id"], row["id"]),
        ).fetchall()
        if not items:
            continue
        states = {d["state"] for d in items}
        state = (
            "uncertain"
            if "uncertain" in states
            else "failed"
            if "failed" in states
            else "completed"
        )
        error = ", ".join(d["error"] or d["state"] for d in items if d["state"] != "succeeded")
        output = {d["destination"]: json.loads(d["result"]) for d in items}
        db.execute(
            "UPDATE workflow_steps SET attempts=? WHERE run_id=? AND id=?",
            (sum(d["attempts"] for d in items), row["run_id"], row["id"]),
        )
        if row["kind"] == "fanout" and len(canonical(output).encode()) > 1024 * 1024:
            output = {
                d["destination"]: {"state": d["state"], "receipt_in_ledger": True} for d in items
            }
        store.finish_in(
            db,
            row,
            state,
            output if row["kind"] == "fanout" else next(iter(output.values())),
            error,
        )


def callback(
    store: BusinessStore, run: str, step: str, body: dict[str, Any], actor: dict[str, Any]
) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise ValueError("Expected a callback object")
    result = bounded_json(body, 65536)
    with store.journal.transaction() as db:
        row = db.execute(
            """SELECT s.*,t.result,t.due FROM workflow_steps s JOIN workflow_timers t
        ON s.run_id=t.run_id AND s.id=t.step WHERE s.run_id=? AND s.id=? AND s.kind='callback'""",
            (run, step),
        ).fetchone()
        if not row:
            raise KeyError("No callback scheduled")
        node = json.loads(row["node"])
        if actor["role"] != "admin" and node.get("callback_actor") != actor["id"]:
            raise PermissionError("Callback belongs to another account")
        if row["result"] == result:
            return {"duplicate": True}
        if row["state"] != "waiting_callback" or row["due"] <= time.time():
            raise ConflictError("This callback is closed")
        err = next(Draft202012Validator(node["callback_schema"]).iter_errors(body), None)
        if err:
            raise ValueError(err.message)
        db.execute(
            "UPDATE workflow_timers SET state='received',result=? WHERE run_id=? AND step=?",
            (result, run, step),
        )
        Journal.audit(db, "callback.received", run, {"actor": actor["id"], "step": step})
        store.finish_in(db, row, "completed", body)
    return {"duplicate": False}


def reopen(db: sqlite3.Connection, identifier: str) -> None:
    """Reconcile a workflow with a delivery replay or manual resolution."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='workflow_deliveries'").fetchone():
        return
    link = db.execute(
        "SELECT * FROM workflow_deliveries WHERE delivery_id=?", (identifier,)
    ).fetchone()
    if link:
        key = link["run_id"], link["step"]
        if db.execute(
            "SELECT 1 FROM compensation_tasks WHERE run_id=? AND source_step=?", key
        ).fetchone():
            raise ConflictError("Compensation already started. Create a new workflow run.")
        db.execute(
            "UPDATE workflow_steps SET state='waiting_delivery' WHERE run_id=? AND id=?", key
        )
