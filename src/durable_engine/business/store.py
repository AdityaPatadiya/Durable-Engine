"""Transactional business state sharing the existing acceptance journal."""

from __future__ import annotations

import fnmatch
import json
import sqlite3
import time
import uuid
from typing import Any

from jsonschema import Draft202012Validator

from durable_engine.business.models import Connection, Workflow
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
    for node in workflow.steps:
        connection = {}
        if node.kind == "action":
            connection = definition(db, "connection", node.connection)
            if not connection["enabled"]:
                raise ConflictError(f"Application is disabled: {node.connection}")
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
                node.model_dump_json(),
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
    db: sqlite3.Connection, pipeline: str, event_seq: int, event: dict[str, Any]
) -> list[dict[str, Any]]:
    if not db.execute("SELECT name FROM sqlite_master WHERE name='definitions'").fetchone():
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
                f"event:{event_seq}",
                event=event,
            )
        )
    return result


class BusinessStore:
    def __init__(self, journal: Journal):
        self.journal = journal
        with journal.transaction() as db:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    db.execute(statement)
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
                    if step.kind == "action":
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

    def claim(self, owner: str) -> dict[str, Any] | None:
        now = time.time()
        with self.journal.transaction() as db:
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
                "AND r.state NOT IN ('rejected','canceled') "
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
                if any(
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
                        self.refresh(db, row["run_id"])
                        continue
                    if kind == "document":
                        partner = str(bind(node["partner"], context))
                        po = str(bind(node["po_number"], context))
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
                        timeline(
                            db,
                            row["case_id"],
                            "document.requested",
                            {"request_id": identifier, "partner_id": partner, "po_number": po},
                        )
                        self.refresh(db, row["run_id"])
                        continue
                    from durable_engine.business.connectors import prepare

                    request = (
                        json.loads(row["request"])
                        if row["request"]
                        else prepare(
                            json.loads(row["connection"]),
                            node["operation"],
                            bind(node["inputs"], context),
                        )
                    )
                    token = uuid.uuid4().hex
                    db.execute(
                        (
                            "UPDATE workflow_steps SET state='running',request=?,lease_token="
                            "?,lease_until=?,sending=0,attempts=attempts+1,cycle_attempts=cyc"
                            "le_attempts+1,updated=? WHERE run_id=? AND id=?"
                        ),
                        (bounded_json(request), token, now + 90, now, row["run_id"], row["id"]),
                    )
                    return {
                        **dict(row),
                        "request": request,
                        "lease_token": token,
                        "attempts": row["attempts"] + 1,
                        "cycle_attempts": row["cycle_attempts"] + 1,
                    }
                except (ValueError, KeyError, TypeError) as exc:
                    self.finish_in(db, row, "failed", None, str(exc))
            return None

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
        self.refresh(db, row["run_id"])

    def sending(self, job: dict[str, Any]) -> bool:
        with self.journal.transaction() as db:
            return (
                db.execute(
                    (
                        "UPDATE workflow_steps SET sending=1 WHERE run_id=? AND id=? AND leas"
                        "e_token=? AND state='running' AND lease_until>=?"
                    ),
                    (job["run_id"], job["id"], job["lease_token"], time.time()),
                ).rowcount
                == 1
            )

    def finish(
        self,
        job: dict[str, Any],
        state: str,
        output: Any = None,
        error: str = "",
        ambiguous: bool = False,
    ) -> bool:
        with self.journal.transaction() as db:
            row = db.execute(
                (
                    "SELECT * FROM workflow_steps WHERE run_id=? AND id=? AND lease_token=? A"
                    "ND state='running' AND lease_until>=?"
                ),
                (job["run_id"], job["id"], job["lease_token"], time.time()),
            ).fetchone()
            if not row:
                return False
            unresolved = bool(row["ambiguous"] or ambiguous or state == "uncertain")
            if (
                state == "retry"
                and row["cycle_attempts"] >= json.loads(row["node"])["max_attempts"]
            ):
                state = "uncertain" if unresolved else "failed"
            if state == "failed" and unresolved:
                state = "uncertain"
            db.execute(
                "UPDATE workflow_steps SET ambiguous=? WHERE run_id=? AND id=?",
                (int(unresolved and state != "completed"), job["run_id"], job["id"]),
            )
            if state == "retry":
                db.execute(
                    (
                        "UPDATE workflow_steps SET state='pending',available=?,lease_token=NU"
                        "LL,error=?,updated=? WHERE run_id=? AND id=?"
                    ),
                    (
                        time.time() + min(30, 0.25 * 2 ** min(row["cycle_attempts"], 6)),
                        error[:2000],
                        time.time(),
                        job["run_id"],
                        job["id"],
                    ),
                )
                return True
            self.finish_in(db, row, state, output, error)
            return True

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
