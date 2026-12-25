"""Transactional business state sharing the existing acceptance journal."""

from __future__ import annotations

import fnmatch
import json
import sqlite3
import time
import uuid
from typing import Any

from jsonschema import Draft202012Validator

from durable_engine.business import authenticity, events, mail, partner_services, payables
from durable_engine.business.models import Connection, Workflow
from durable_engine.durable import files
from durable_engine.durable.models import canonical, digest
from durable_engine.durable.rules import assign, bind, bounded_json, lookup
from durable_engine.durable.store import ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS business_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS templates(
 id TEXT PRIMARY KEY,kind TEXT NOT NULL,body TEXT NOT NULL,source TEXT NOT NULL,
 created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS definitions(kind TEXT NOT NULL,id TEXT NOT NULL,revision INTEGER NOT
 NULL,
 body TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(kind,id,revision));
CREATE TABLE IF NOT EXISTS cases(id TEXT PRIMARY KEY,category TEXT NOT NULL,external_key TEXT
 NOT NULL,
 title TEXT NOT NULL,partner_id TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL,
 created REAL NOT NULL,updated REAL NOT NULL,UNIQUE(category,external_key));
CREATE TABLE IF NOT EXISTS case_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,case_id TEXT NOT
 NULL REFERENCES cases(id),
 kind TEXT NOT NULL,actor TEXT NOT NULL,body TEXT NOT NULL,created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS case_timeline ON case_events(case_id,seq);
CREATE TABLE IF NOT EXISTS workflow_runs(id TEXT PRIMARY KEY,workflow TEXT NOT NULL,revision
 INTEGER NOT NULL,
 case_id TEXT NOT NULL REFERENCES cases(id),request_key TEXT NOT NULL,input TEXT NOT
 NULL,current_input TEXT NOT NULL,
 event TEXT NOT NULL,state TEXT NOT NULL,error TEXT NOT NULL DEFAULT '',created REAL NOT
 NULL,updated REAL NOT NULL,
 UNIQUE(workflow,request_key));
CREATE TABLE IF NOT EXISTS workflow_steps(run_id TEXT NOT NULL REFERENCES workflow_runs(id),id
 TEXT NOT NULL,
 name TEXT NOT NULL,kind TEXT NOT NULL,node TEXT NOT NULL,connection TEXT NOT NULL,state TEXT
 NOT NULL,
 output TEXT,request TEXT,attempts INTEGER NOT NULL DEFAULT 0,cycle_attempts INTEGER NOT NULL
 DEFAULT 0,
 available REAL NOT NULL,lease_token TEXT,lease_until REAL,sending INTEGER NOT NULL DEFAULT 0,
 ambiguous INTEGER NOT NULL DEFAULT 0,error TEXT NOT NULL DEFAULT '',updated REAL NOT
 NULL,PRIMARY KEY(run_id,id));
CREATE INDEX IF NOT EXISTS workflow_ready ON workflow_steps(state,available);
CREATE TABLE IF NOT EXISTS approvals(id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node_id TEXT NOT NULL,
 case_id TEXT NOT NULL REFERENCES cases(id),title TEXT NOT NULL,reviewer_role TEXT NOT NULL,
 fields TEXT NOT NULL,state TEXT NOT NULL,version INTEGER NOT NULL DEFAULT 1,decision TEXT,actor
 TEXT,
 note TEXT NOT NULL DEFAULT '',created REAL NOT NULL,updated REAL NOT NULL,UNIQUE(run_id,node_id));
CREATE TABLE IF NOT EXISTS document_requests(id TEXT PRIMARY KEY,run_id TEXT NOT NULL,node_id
 TEXT NOT NULL,
 case_id TEXT NOT NULL REFERENCES cases(id),partner_id TEXT NOT NULL,po_number TEXT NOT
 NULL,title TEXT NOT NULL,
 state TEXT NOT NULL,created REAL NOT NULL,UNIQUE(run_id,node_id));
CREATE TABLE IF NOT EXISTS documents(id TEXT PRIMARY KEY,case_id TEXT NOT NULL REFERENCES cases(id),
 request_id TEXT,partner_id TEXT NOT NULL,filename TEXT NOT NULL,storage_name TEXT NOT
 NULL,sha256 TEXT NOT NULL,
 size INTEGER NOT NULL,media_type TEXT NOT NULL,state TEXT NOT NULL,extracted TEXT NOT NULL
 DEFAULT '{}',
 raw_text TEXT NOT NULL DEFAULT '',validation TEXT NOT NULL DEFAULT '{}',version INTEGER NOT
 NULL DEFAULT 1,
 actor TEXT NOT NULL,note TEXT NOT NULL DEFAULT '',created REAL NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS purchase_orders(id TEXT PRIMARY KEY,partner_id TEXT NOT NULL,body
 TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS app_records(connection_id TEXT NOT NULL,collection TEXT NOT NULL,id
 TEXT NOT NULL,
 body TEXT NOT NULL,version INTEGER NOT NULL,updated REAL NOT NULL,PRIMARY
 KEY(connection_id,collection,id));
CREATE TABLE IF NOT EXISTS action_receipts(id TEXT PRIMARY KEY,request_hash TEXT NOT NULL,output
 TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sync_runs(id TEXT PRIMARY KEY,config_id TEXT NOT NULL,config TEXT NOT
 NULL,state TEXT NOT NULL,
 dry_run INTEGER NOT NULL,plan TEXT NOT NULL DEFAULT '[]',stats TEXT NOT NULL DEFAULT '{}',error
 TEXT NOT NULL DEFAULT '',
 lease_token TEXT,lease_until REAL,created REAL NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sync_conflicts(id TEXT PRIMARY KEY,sync_run TEXT NOT NULL,case_id
 TEXT NOT NULL,
 body TEXT NOT NULL,state TEXT NOT NULL,decision TEXT,actor TEXT,note TEXT NOT NULL DEFAULT
 '',created REAL NOT NULL);
"""


def definition(db: sqlite3.Connection, kind: str, identifier: str) -> dict[str, Any]:
    row = db.execute(
        "SELECT * FROM definitions WHERE kind=? AND id=? ORDER BY revision DESC LIMIT 1",
        (kind, identifier),
    ).fetchone()
    if not row:
        raise KeyError(f"{kind.title()} not found")
    return {**json.loads(row["body"]), "revision": row["revision"]}


def timeline(
    db: sqlite3.Connection, case_id: str, kind: str, body: dict[str, Any], actor: str = "engine"
) -> None:
    if len(canonical(body).encode()) > 120 * 1024:
        body = {
            k: v for k, v in body.items() if k in ("run_id", "step", "document_id", "name", "error")
        }
        body["summary"] = "See the original record for full details"
    db.execute(
        "INSERT INTO case_events(case_id,kind,actor,body,created) VALUES(?,?,?,?,?)",
        (case_id, kind, actor, bounded_json(body, 128 * 1024), time.time()),
    )
    db.execute("UPDATE cases SET updated=? WHERE id=?", (time.time(), case_id))
    Journal.audit(db, kind, case_id, {"actor": actor, **body})


def create_case(
    db: sqlite3.Connection,
    category: str,
    key: str,
    title: str,
    partner: str = "",
    data: dict[str, Any] | None = None,
) -> str:
    old = db.execute(
        "SELECT id,partner_id FROM cases WHERE category=? AND external_key=?", (category, key)
    ).fetchone()
    if old:
        if old["partner_id"] != partner:
            raise ConflictError("This business reference belongs to a different partner")
        return str(old["id"])
    identifier = uuid.uuid4().hex
    now = time.time()
    db.execute(
        "INSERT INTO cases VALUES(?,?,?,?,?,?,?,?,?)",
        (
            identifier,
            category,
            key,
            title[:200],
            partner,
            "open",
            bounded_json(data or {}),
            now,
            now,
        ),
    )
    timeline(db, identifier, "case.created", {"reference": key, "title": title[:200]})
    return identifier


def start_run(
    db: sqlite3.Connection,
    config: dict[str, Any],
    data: dict[str, Any],
    request_key: str,
    actor: str = "operator",
    case_id: str | None = None,
    event: dict[str, Any] | None = None,
    *,
    parent: str = "",
    parent_run: str = "",
) -> dict[str, Any]:
    old = db.execute(
        "SELECT * FROM workflow_runs WHERE workflow=? AND request_key=?",
        (config["id"], request_key),
    ).fetchone()
    if old:
        if old["input"] != bounded_json(data):
            raise ConflictError("This workflow request key already belongs to different input")
        return {
            "id": old["id"],
            "case_id": old["case_id"],
            "duplicate": True,
            "state": old["state"],
        }
    workflow = Workflow.model_validate({k: v for k, v in config.items() if k != "revision"})
    if not workflow.enabled:
        raise ConflictError("Workflow is disabled")
    errors = list(Draft202012Validator(workflow.input_schema).iter_errors(data))
    if errors:
        error = errors[0]
        raise ValueError(
            f"Workflow input {'.'.join(map(str, error.path)) or 'data'}: {error.message}"
        )
    if (
        db.execute(
            "SELECT COUNT(*) FROM workflow_runs WHERE state NOT IN ('completed','rejected"
            "','canceled')"
        ).fetchone()[0]
        >= 10000
    ):
        raise ConflictError("Workflow backlog has reached its workspace limit")
    context = {"input": data, "event": event or {}, "steps": {}}
    partner = str(lookup(data, workflow.partner_field, ""))
    if case_id:
        case = db.execute("SELECT * FROM cases WHERE id=?", (case_id,)).fetchone()
        if not case:
            raise KeyError("Case not found")
        if partner and partner != case["partner_id"]:
            raise ConflictError("Workflow input partner does not match the case")
    else:
        key = str(bind(workflow.case_key, context))
        if not 1 <= len(key) <= 200:
            raise ValueError("Business reference must contain 1–200 characters")
        case_id = create_case(
            db, workflow.category, key, str(bind(workflow.case_title, context)), partner, data
        )
    identifier = uuid.uuid4().hex
    now = time.time()
    db.execute(
        "INSERT INTO workflow_runs(id,workflow,revision,case_id,request_key,input,"
        "current_input,event,state,created,updated) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (
            identifier,
            workflow.id,
            config["revision"],
            case_id,
            request_key,
            bounded_json(data),
            bounded_json(data),
            bounded_json(event or {}),
            "running",
            now,
            now,
        ),
    )
    path = events.extend(events.lineage(db, parent, parent_run), "workflow:" + workflow.id)
    db.execute("INSERT INTO run_causes VALUES(?,?,?)", (identifier, parent, canonical(path)))
    events.emit(
        db, "workflow.started", {"workflow": workflow.id, "run_id": identifier}, case_id, identifier
    )
    for node in workflow.steps:
        connection: dict[str, Any] = {}
        if node.kind in {"action", "compensation"}:
            connection = definition(db, "connection", node.connection)
            if not connection["enabled"]:
                raise ConflictError(f"Application is disabled: {node.connection}")
        if node.kind in {"verification", "document"}:
            from durable_engine.business.verification import profile

            connection = profile(db, node.profile)
        db.execute(
            (
                "INSERT INTO workflow_steps(run_id,id,name,kind,node,connection,state,availab"
                "le,updated) VALUES(?,?,?,?,?,?,?,?,?)"
            ),
            (
                identifier,
                node.id,
                node.name,
                node.kind,
                node.model_dump_json(by_alias=True),
                bounded_json(connection),
                "pending",
                now,
                now,
            ),
        )
    db.execute("UPDATE cases SET state='running',updated=? WHERE id=?", (now, case_id))
    timeline(
        db,
        case_id,
        "workflow.started",
        {"run_id": identifier, "workflow": workflow.id, "revision": config["revision"]},
        actor,
    )
    return {"id": identifier, "case_id": case_id, "duplicate": False, "state": "running"}


def enqueue_triggers(
    db: sqlite3.Connection,
    pipeline: str,
    event_seq: int,
    event: dict[str, Any],
    *,
    parent: str = "",
    case_id: str = "",
) -> list[dict[str, Any]]:
    if not db.execute("SELECT name FROM sqlite_master WHERE name='definitions'").fetchone():
        return []
    identity = "ingress:" + str(event_seq)
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='event_outbox'").fetchone():
        if pipeline == "internal":
            raise ValueError("The internal event stream is reserved")
        events.emit(
            db,
            event["type"],
            event["data"],
            case_id,
            source=pipeline,
            identifier=identity,
            parent=parent,
            envelope=event,
        )
    else:
        return []
    rows = db.execute(
        "SELECT d.* FROM definitions d JOIN (SELECT id,MAX(revision) r FROM definitions "
        "WHERE kind='workflow' GROUP BY id) x "
        "ON d.id=x.id AND d.revision=x.r WHERE d.kind='workflow'"
    ).fetchall()
    result = []
    for row in rows:
        body = json.loads(row["body"])
        trigger = body.get("trigger")
        if not body["enabled"] or not trigger or trigger["pipeline"] != pipeline:
            continue
        if not any(fnmatch.fnmatchcase(event["type"], kind) for kind in trigger["event_types"]):
            continue
        from durable_engine.durable.rules import Condition

        if trigger.get("when") and not Condition.model_validate(trigger["when"]).matches(
            {"event": event, "input": event["data"], "data": event["data"]}
        ):
            continue
        result.append(
            start_run(
                db,
                {**body, "revision": row["revision"]},
                event["data"],
                identity,
                event=event,
                parent=identity,
                case_id=case_id or None,
            )
        )
    if result and not case_id:
        db.execute("UPDATE event_outbox SET case_id=? WHERE id=?", (result[0]["case_id"], identity))
    return result


class BusinessStore:
    def __init__(self, journal: Journal):
        from durable_engine.business import exchange

        self.journal = journal
        with journal.transaction() as db:
            for statement in (
                SCHEMA
                + events.SCHEMA
                + files.SCHEMA
                + payables.SCHEMA
                + authenticity.SCHEMA
                + mail.SCHEMA
                + partner_services.SCHEMA
                + exchange.SCHEMA
            ).split(";"):
                if statement.strip():
                    db.execute(statement)
            payables.migrate(db)
            version = db.execute("SELECT value FROM business_meta WHERE key='version'").fetchone()
            if version and version[0] != "1":
                raise RuntimeError("Unsupported business schema")
            db.execute("INSERT OR IGNORE INTO business_meta VALUES('version','1')")

    def put(self, kind: str, body: dict[str, Any], actor: str = "operator") -> dict[str, Any]:
        if kind not in {"workflow", "connection", "sync"}:
            raise ValueError("Unknown definition kind")
        from durable_engine.business.models import SyncConfig

        model_type: Any = {"workflow": Workflow, "connection": Connection, "sync": SyncConfig}[kind]
        model = model_type.model_validate(body)
        config = model.model_dump(mode="json", by_alias=True)
        serialized = bounded_json(config)
        with self.journal.transaction() as db:
            if kind == "workflow":
                for step in model.steps:
                    if step.kind in {"document", "verification"}:
                        from durable_engine.business.verification import profile

                        profile(db, step.profile)
                    if step.kind == "subworkflow":
                        definition(db, "workflow", step.workflow)
                    if (
                        step.kind == "fanout"
                        and not db.execute(
                            "SELECT 1 FROM pipelines WHERE id=?", (step.pipeline,)
                        ).fetchone()
                    ):
                        raise ValueError("Unknown fan-out pipeline")
                    if step.kind in {"action", "compensation"}:
                        connection = definition(db, "connection", step.connection)
                        from durable_engine.business.connectors import operations_for

                        if step.operation not in operations_for(connection):
                            raise ValueError(
                                f"Unknown operation {step.operation} for {step.connection}"
                            )
            if kind == "sync":
                for connection_id in (model.left_connection, model.right_connection):
                    connection = definition(db, "connection", connection_id)
                    from durable_engine.business.connectors import operations_for

                    if not {"records.list", "records.put"} <= operations_for(connection).keys():
                        raise ValueError("Synchronization needs record list/update operations")
            old = db.execute(
                "SELECT * FROM definitions WHERE kind=? AND id=? ORDER BY revision DESC LIMIT 1",
                (kind, model.id),
            ).fetchone()
            if old and old["body"] == serialized:
                return {**config, "revision": old["revision"]}
            revision = old["revision"] + 1 if old else 1
            db.execute(
                "INSERT INTO definitions VALUES(?,?,?,?,?)",
                (kind, model.id, revision, serialized, time.time()),
            )
            Journal.audit(
                db,
                "business.definition_saved",
                model.id,
                {"kind": kind, "revision": revision, "actor": actor, "hash": digest(serialized)},
            )
        return {**config, "revision": revision}

    def get(self, kind: str, identifier: str) -> dict[str, Any]:
        with self.journal.lock:
            return definition(self.journal.db, kind, identifier)

    def definitions(self, kind: str) -> list[dict[str, Any]]:
        with self.journal.lock:
            rows = self.journal.db.execute(
                "SELECT d.* FROM definitions d JOIN "
                "(SELECT id,MAX(revision) r FROM definitions WHERE kind=? GROUP BY id) x "
                "ON d.id=x.id AND d.revision=x.r WHERE d.kind=? ORDER BY d.id",
                (kind, kind),
            ).fetchall()
            return [{**json.loads(row["body"]), "revision": row["revision"]} for row in rows]

    def start(
        self,
        identifier: str,
        data: dict[str, Any],
        key: str,
        actor: str = "operator",
        case_id: str | None = None,
    ) -> dict[str, Any]:
        with self.journal.transaction() as db:
            return start_run(db, definition(db, "workflow", identifier), data, key, actor, case_id)

    def context(self, db: sqlite3.Connection, run_id: str) -> dict[str, Any]:
        run = db.execute("SELECT * FROM workflow_runs WHERE id=?", (run_id,)).fetchone()
        case = db.execute("SELECT * FROM cases WHERE id=?", (run["case_id"],)).fetchone()
        steps = {
            r["id"]: json.loads(r["output"]) if r["output"] else None
            for r in db.execute("SELECT id,output FROM workflow_steps WHERE run_id=?", (run_id,))
        }
        return {
            "input": json.loads(run["current_input"]),
            "original_input": json.loads(run["input"]),
            "run": {"id": run_id, "workflow": run["workflow"]},
            "event": json.loads(run["event"]),
            "steps": steps,
            "case": dict(case),
        }

    def refresh(self, db: sqlite3.Connection, run_id: str) -> None:
        run = db.execute("SELECT * FROM workflow_runs WHERE id=?", (run_id,)).fetchone()
        states = {
            r[0] for r in db.execute("SELECT state FROM workflow_steps WHERE run_id=?", (run_id,))
        }
        if "rejected" in states:
            state = "rejected"
        elif states & {"failed", "uncertain"}:
            state = "attention"
        elif states <= {"completed", "skipped"}:
            state = "completed"
        elif (
            "waiting_child" in states
            and db.execute(
                "SELECT 1 FROM child_runs c JOIN workflow_runs r ON c.child=r.id WHERE "
                "c.run_id=? AND r.state='attention'",
                (run_id,),
            ).fetchone()
        ):
            state = "attention"
        elif "waiting_callback" in states:
            state = "waiting_callback"
        elif "waiting_timer" in states:
            state = "waiting_timer"
        elif "waiting_document" in states:
            state = "waiting_document"
        elif "waiting_approval" in states:
            state = "waiting_approval"
        else:
            state = "running"
        db.execute(
            "UPDATE workflow_runs SET state=?,updated=? WHERE id=?", (state, time.time(), run_id)
        )
        active = {
            r[0]
            for r in db.execute(
                "SELECT state FROM workflow_runs WHERE case_id=?", (run["case_id"],)
            )
        }
        case_state = next(
            (
                s
                for s in (
                    "attention",
                    "waiting_document",
                    "waiting_callback",
                    "waiting_timer",
                    "waiting_approval",
                    "running",
                    "rejected",
                )
                if s in active
            ),
            "completed",
        )
        db.execute(
            "UPDATE cases SET state=?,updated=? WHERE id=?",
            (case_state, time.time(), run["case_id"]),
        )
        if run["state"] != state:
            timeline(db, run["case_id"], "workflow." + state, {"run_id": run_id})
            events.emit(
                db,
                "workflow." + state,
                {"run_id": run_id, "workflow": run["workflow"]},
                run["case_id"],
                run_id,
            )

            owner = db.execute("SELECT run_id FROM child_runs WHERE child=?", (run_id,)).fetchone()
            if owner:
                self.refresh(db, owner[0])

    def advance(self) -> None:
        from durable_engine.business import execution
        from durable_engine.durable.store import CapacityError

        now = time.time()
        with self.journal.transaction() as db:
            files.advance(self.journal, db)
            events.dispatch(self, db)
            execution.resume(self, db)
            # Recover leases created by the pre-journal workflow runner.
            for row in db.execute(
                (
                    "SELECT s.*,r.case_id FROM workflow_steps s JOIN workflow_runs r ON r.id="
                    "s.run_id WHERE s.state='running' AND s.lease_until<?"
                ),
                (now,),
            ).fetchall():
                connection = json.loads(row["connection"])
                request = json.loads(row["request"] or "{}")
                safe = connection.get("kind") == "local" or request.get("safe", True)
                state = "pending" if not row["sending"] or safe else "uncertain"
                if row["cycle_attempts"] >= json.loads(row["node"])["max_attempts"]:
                    state = "uncertain" if row["sending"] or row["ambiguous"] else "failed"
                db.execute(
                    (
                        "UPDATE workflow_steps SET state=?,ambiguous=MAX(ambiguous,sending),l"
                        "ease_token=NULL,error=? WHERE run_id=? AND id=?"
                    ),
                    (state, "Worker interrupted", row["run_id"], row["id"]),
                )
                self.refresh(db, row["run_id"])
            rows = db.execute(
                "SELECT s.*,r.case_id,r.current_input FROM workflow_steps s "
                "JOIN workflow_runs r ON r.id=s.run_id "
                "WHERE s.state='pending' AND s.available<=? "
                "AND (r.state NOT IN ('rejected','canceled') OR s.kind='compensation') "
                "AND NOT EXISTS (SELECT 1 FROM json_each(s.node,'$.depends_on') dep "
                "JOIN workflow_steps p ON p.run_id=s.run_id AND p.id=dep.value "
                "WHERE p.state NOT IN ('completed','skipped') AND NOT "
                "(s.kind='compensation' AND p.state IN ('failed','rejected'))) "
                "ORDER BY r.created,s.rowid LIMIT 200",
                (now,),
            ).fetchall()
            for row in rows:
                node = json.loads(row["node"])
                parents = {
                    r["id"]: r["state"]
                    for r in db.execute(
                        "SELECT id,state FROM workflow_steps WHERE run_id=?", (row["run_id"],)
                    )
                }
                if node["kind"] == "compensation":
                    if (
                        parents[node["on_failure"]] not in {"failed", "rejected"}
                        or parents[node["compensate"]] != "completed"
                    ):
                        self.finish_in(db, row, "skipped", {"reason": "No compensation required"})
                        continue
                elif any(
                    parents.get(parent) not in {"completed", "skipped"}
                    for parent in node["depends_on"]
                ):
                    continue
                context = self.context(db, row["run_id"])
                try:
                    from durable_engine.durable.rules import Condition

                    if node.get("when") and not Condition.model_validate(node["when"]).matches(
                        context
                    ):
                        self.finish_in(
                            db, row, "skipped", {"reason": "Routing condition did not match"}
                        )
                        continue
                    kind = node["kind"]
                    if kind == "condition":
                        self.finish_in(
                            db,
                            row,
                            "completed",
                            {
                                "matched": Condition.model_validate(node["condition"]).matches(
                                    context
                                )
                            },
                        )
                        continue
                    if kind == "set":
                        self.finish_in(db, row, "completed", bind(node["inputs"], context))
                        continue
                    if kind == "approval":
                        identifier = digest(row["run_id"] + ":" + row["id"])[:32]
                        title = str(bind(node.get("title") or node["name"], context))
                        db.execute(
                            (
                                "INSERT OR IGNORE INTO approvals(id,run_id,node_id,case_id,ti"
                                "tle,reviewer_role,fields,state,created,updated) VALUES(?,?,?"
                                ",?,?,?,?,'pending',?,?)"
                            ),
                            (
                                identifier,
                                row["run_id"],
                                row["id"],
                                row["case_id"],
                                title,
                                node["reviewer_role"],
                                canonical(node["editable_fields"]),
                                now,
                                now,
                            ),
                        )
                        db.execute(
                            (
                                "UPDATE workflow_steps SET state='waiting_approval',updated=?"
                                " WHERE run_id=? AND id=?"
                            ),
                            (now, row["run_id"], row["id"]),
                        )
                        timeline(
                            db,
                            row["case_id"],
                            "approval.requested",
                            {
                                "approval_id": identifier,
                                "title": title,
                                "role": node["reviewer_role"],
                            },
                        )
                        events.emit(
                            db,
                            "approval.requested",
                            {
                                "approval_id": identifier,
                                "title": title,
                                "role": node["reviewer_role"],
                            },
                            row["case_id"],
                            row["run_id"],
                            row["id"],
                        )
                        self.refresh(db, row["run_id"])
                        continue
                    if kind == "document":
                        partner = str(bind(node["partner"], context))
                        po = str(bind(node["po_number"], context))
                        if (
                            not partner
                            or partner != context["case"]["partner_id"]
                            or not po.strip()
                        ):
                            raise ValueError(
                                "A matching case partner and a document reference are required"
                            )
                        identifier = digest(row["run_id"] + ":" + row["id"])[:32]
                        db.execute(
                            (
                                "INSERT OR IGNORE INTO document_requests VALUES(?,?,?,?,?,?,?"
                                ",'open',?)"
                            ),
                            (
                                identifier,
                                row["run_id"],
                                row["id"],
                                row["case_id"],
                                partner,
                                po,
                                node["title"] or node["name"],
                                now,
                            ),
                        )
                        db.execute(
                            (
                                "UPDATE workflow_steps SET state='waiting_document',updated=?"
                                " WHERE run_id=? AND id=?"
                            ),
                            (now, row["run_id"], row["id"]),
                        )
                        db.execute(
                            "INSERT OR IGNORE INTO request_profiles VALUES(?,?)",
                            (identifier, row["connection"]),
                        )
                        events.emit(
                            db,
                            "document.requested",
                            {
                                "request_id": identifier,
                                "partner_id": partner,
                                "reference": po,
                                "profile": node.get("profile", "invoice"),
                            },
                            row["case_id"],
                            row["run_id"],
                            row["id"],
                        )
                        timeline(
                            db,
                            row["case_id"],
                            "document.requested",
                            {"request_id": identifier, "partner_id": partner, "po_number": po},
                        )
                        self.refresh(db, row["run_id"])
                        continue
                    db.execute("SAVEPOINT step")
                    try:
                        execution.advance(self, db, row, node, context)
                    except Exception:
                        db.execute("ROLLBACK TO step")
                        raise
                    finally:
                        db.execute("RELEASE step")
                except CapacityError:
                    db.execute(
                        "UPDATE workflow_steps SET available=? WHERE run_id=? AND id=?",
                        (now + 2, row["run_id"], row["id"]),
                    )
                except (ValueError, KeyError, TypeError, OverflowError) as exc:
                    self.finish_in(db, row, "failed", None, str(exc))

    def finish_in(
        self, db: sqlite3.Connection, row: Any, state: str, output: Any, error: str = ""
    ) -> None:
        db.execute(
            (
                "UPDATE workflow_steps SET state=?,output=?,error=?,lease_token=NULL,lease_un"
                "til=NULL,updated=? WHERE run_id=? AND id=?"
            ),
            (
                state,
                bounded_json(output) if output is not None else None,
                error[:2000],
                time.time(),
                row["run_id"],
                row["id"],
            ),
        )
        run = db.execute(
            "SELECT case_id FROM workflow_runs WHERE id=?", (row["run_id"],)
        ).fetchone()
        timeline(
            db,
            run["case_id"],
            "step." + state,
            {
                "run_id": row["run_id"],
                "step": row["id"],
                "name": row["name"],
                "output": output,
                "error": error[:2000],
            },
        )
        kind = row["kind"]
        if kind == "compensation":
            db.execute(
                "UPDATE compensation_tasks SET state=? WHERE run_id=? AND step=?",
                (state, row["run_id"], row["id"]),
            )
        if kind in {"action", "compensation", "approval", "callback", "verification", "fanout"}:
            name = kind + "." + state
            if kind == "action" and state == "completed":
                operation = json.loads(row["node"])["operation"]
                name = {
                    "stock.reserve": "stock.reserved",
                    "stock.release": "stock.released",
                    "order.create": "order.created",
                    "shipment.create": "shipment.created",
                    "shipment.change": "shipment.changed",
                    "ticket.create": "ticket.created",
                    "shipment.decision": "shipment.decision_recorded",
                    "invoice.register": "invoice.registered",
                }.get(operation, name)
            detail = {"step": row["id"], "run_id": row["run_id"]}
            if output and len(canonical(output).encode()) <= 65536:
                detail["output"] = output
            try:
                events.emit(db, name, detail, run["case_id"], row["run_id"], row["id"])
            except ValueError:
                # A deeply nested receiver response can exceed the event envelope depth.
                if "output" not in detail:
                    raise
                del detail["output"]
                events.emit(db, name, detail, run["case_id"], row["run_id"], row["id"])
        self.refresh(db, row["run_id"])

    def decide(
        self,
        identifier: str,
        decision: str,
        changes: dict[str, Any],
        note: str,
        actor: dict[str, Any],
        version: int,
    ) -> dict[str, Any]:
        if decision not in {"approve", "reject"} or not note.strip():
            raise ValueError("A decision and review note are required")
        with self.journal.transaction() as db:
            row = db.execute("SELECT * FROM approvals WHERE id=?", (identifier,)).fetchone()
            if not row:
                raise KeyError("Approval not found")
            if actor["role"] != "admin" and actor["role"] != row["reviewer_role"]:
                raise PermissionError("This approval is assigned to another role")
            if row["state"] != "pending" or row["version"] != version:
                raise ConflictError("This approval has already changed")
            fields = {field["path"]: field for field in json.loads(row["fields"])}
            if not set(changes) <= fields.keys():
                raise ValueError("Only the declared proposal fields can be edited")
            run = db.execute(
                "SELECT current_input FROM workflow_runs WHERE id=?", (row["run_id"],)
            ).fetchone()
            data = json.loads(run[0])
            for path, value in changes.items():
                schema = {"type": fields[path]["type"]}
                if not Draft202012Validator(schema).is_valid(value):
                    raise ValueError(f"Invalid value for {path}")
                assign(data, path, value)
            for path, field in fields.items():
                if field["required"] and lookup(data, path, None) in (None, ""):
                    raise ValueError(f"{path} is required")
            # Validate against the RUN revision, not a subsequently edited workflow.
            revision = db.execute(
                "SELECT workflow,revision FROM workflow_runs WHERE id=?", (row["run_id"],)
            ).fetchone()
            frozen = json.loads(
                db.execute(
                    "SELECT body FROM definitions WHERE kind='workflow' AND id=? AND revision=?",
                    tuple(revision),
                ).fetchone()[0]
            )
            if decision == "approve":
                errors = list(Draft202012Validator(frozen["input_schema"]).iter_errors(data))
                if errors:
                    raise ValueError(errors[0].message)
                db.execute(
                    "UPDATE workflow_runs SET current_input=? WHERE id=?",
                    (bounded_json(data), row["run_id"]),
                )
            db.execute(
                (
                    "UPDATE approvals SET state=?,decision=?,actor=?,note=?,version=version+1"
                    ",updated=? WHERE id=?"
                ),
                (
                    "approved" if decision == "approve" else "rejected",
                    bounded_json(changes),
                    actor["id"],
                    note[:2000],
                    time.time(),
                    identifier,
                ),
            )
            step = db.execute(
                "SELECT * FROM workflow_steps WHERE run_id=? AND id=?",
                (row["run_id"], row["node_id"]),
            ).fetchone()
            timeline(
                db,
                row["case_id"],
                "approval." + decision,
                {"approval_id": identifier, "changes": changes, "note": note[:2000]},
                actor["id"],
            )
            self.finish_in(
                db,
                step,
                "completed" if decision == "approve" else "rejected",
                {"approved": decision == "approve", "changes": changes, "reviewer": actor["id"]},
            )
        return {"id": identifier, "state": "approved" if decision == "approve" else "rejected"}

    def runs(self, limit: int = 100, case_id: str = "") -> list[dict[str, Any]]:
        with self.journal.lock:
            rows = self.journal.db.execute(
                (
                    "SELECT id,workflow,revision,case_id,state,error,created,updated FROM wor"
                    "kflow_runs WHERE (?='' OR case_id=?) ORDER BY created DESC LIMIT ?"
                ),
                (case_id, case_id, min(limit, 200)),
            ).fetchall()
            return [dict(row) for row in rows]

    def run(self, identifier: str) -> dict[str, Any]:
        with self.journal.lock:
            row = self.journal.db.execute(
                "SELECT * FROM workflow_runs WHERE id=?", (identifier,)
            ).fetchone()
            if not row:
                raise KeyError("Workflow run not found")
            result = dict(row)
            for key in ("input", "current_input", "event"):
                result[key] = json.loads(result[key])
            result["steps"] = []
            for step in self.journal.db.execute(
                "SELECT * FROM workflow_steps WHERE run_id=? ORDER BY rowid", (identifier,)
            ):
                item = {key: step[key] for key in step.keys() if key != "lease_token"}  # noqa: SIM118
                for key in ("node", "connection", "output", "request"):
                    item[key] = json.loads(item[key]) if item[key] else None
                item["deliveries"] = [
                    dict(d)
                    for d in self.journal.db.execute(
                        "SELECT d.id,d.destination,d.state,d.attempts,d.error FROM "
                        "workflow_deliveries w JOIN deliveries d ON w.delivery_id=d.id WHERE "
                        "w.run_id=? AND w.step=?",
                        (identifier, step["id"]),
                    )
                ]
                wait = self.journal.db.execute(
                    "SELECT due FROM workflow_timers WHERE run_id=? AND step=?",
                    (identifier, step["id"]),
                ).fetchone()
                if wait:
                    item["due"] = wait[0]
                result["steps"].append(item)
            return result

    def cases(self, partner: str | None = None) -> list[dict[str, Any]]:
        with self.journal.lock:
            return [
                dict(row)
                for row in self.journal.db.execute(
                    (
                        "SELECT id,category,external_key,title,partner_id,state,created,updat"
                        "ed FROM cases WHERE (? IS NULL OR partner_id=?) ORDER BY updated DES"
                        "C LIMIT 200"
                    ),
                    (partner, partner),
                )
            ]

    def case(self, identifier: str) -> dict[str, Any]:
        with self.journal.lock:
            row = self.journal.db.execute(
                "SELECT * FROM cases WHERE id=?", (identifier,)
            ).fetchone()
            if not row:
                raise KeyError("Case not found")
            result = {**dict(row), "data": json.loads(row["data"])}
            result["timeline"] = [
                {**dict(item), "body": json.loads(item["body"])}
                for item in self.journal.db.execute(
                    (
                        "SELECT * FROM (SELECT * FROM case_events WHERE case_id=? ORDER BY se"
                        "q DESC LIMIT 300) ORDER BY seq"
                    ),
                    (identifier,),
                )
            ]
            result["events"] = events.history(self.journal.db, identifier)
            result["deliveries"] = [
                dict(d)
                for d in self.journal.db.execute(
                    "SELECT d.id,d.destination,d.state,d.attempts,d.error,w.run_id,w.step "
                    "FROM deliveries d LEFT JOIN workflow_deliveries w ON w.delivery_id=d.id "
                    "JOIN event_outbox e ON e.id=COALESCE(w.event_id,'ingress:'||d.event_seq) "
                    "WHERE e.case_id=? ORDER BY d.updated DESC LIMIT 200",
                    (identifier,),
                )
            ]
            result["runs"] = self.runs(case_id=identifier)
            result["source_events"] = [
                {"run_id": item["id"], "event": json.loads(item["event"])}
                for item in self.journal.db.execute(
                    "SELECT id,event FROM workflow_runs WHERE case_id=? AND event!='{}' "
                    "ORDER BY created DESC LIMIT 10",
                    (identifier,),
                )
            ]
            result["documents"] = [
                self.document_row(item)
                for item in self.journal.db.execute(
                    "SELECT * FROM documents WHERE case_id=? ORDER BY created DESC", (identifier,)
                )
            ]
            result["requests"] = [
                dict(item)
                for item in self.journal.db.execute(
                    "SELECT * FROM document_requests WHERE case_id=?", (identifier,)
                )
            ]
            return result

    @staticmethod
    def document_row(row: Any) -> dict[str, Any]:
        result = {key: row[key] for key in dict(row) if key != "storage_name"}
        for key in ("extracted", "validation"):
            result[key] = json.loads(result[key])
        return result

    def approvals(self, role: str = "admin", state: str = "pending") -> list[dict[str, Any]]:
        with self.journal.lock:
            result = []
            for row in self.journal.db.execute(
                (
                    "SELECT a.*,r.current_input,c.title case_title FROM approvals a JOIN work"
                    "flow_runs r ON r.id=a.run_id JOIN cases c ON c.id=a.case_id WHERE (?='' "
                    "OR a.state=?) AND (?='admin' OR a.reviewer_role=?) ORDER BY a.created DE"
                    "SC LIMIT 200"
                ),
                (state, state, role, role),
            ):
                result.append(
                    {
                        **dict(row),
                        "fields": json.loads(row["fields"]),
                        "current_input": json.loads(row["current_input"]),
                        "decision": json.loads(row["decision"]) if row["decision"] else None,
                    }
                )
            return result
