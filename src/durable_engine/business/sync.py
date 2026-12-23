"""Two-way field-owner synchronization with previews and explicit conflict review."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import time
import uuid
from typing import Any

from durable_engine.business.connectors import ActionResult, Actions, prepare
from durable_engine.business.models import SyncConfig
from durable_engine.business.store import BusinessStore, create_case, definition, timeline
from durable_engine.durable.models import canonical, digest
from durable_engine.durable.rules import assign, bounded_json, lookup
from durable_engine.durable.store import ConflictError


def begin(
    store: BusinessStore, identifier: str, dry_run: bool = True, actor: str = "operator"
) -> dict[str, Any]:
    with store.journal.transaction() as db:
        config = definition(db, "sync", identifier)
        if not config["enabled"]:
            raise ConflictError("Synchronization is disabled")
        if db.execute(
            (
                "SELECT id FROM sync_runs WHERE config_id=? AND state IN ('queued','running',"
                "'applying')"
            ),
            (identifier,),
        ).fetchone():
            raise ConflictError("A synchronization for this configuration is already active")
        config["left_snapshot"] = definition(db, "connection", config["left_connection"])
        config["right_snapshot"] = definition(db, "connection", config["right_connection"])
        key = uuid.uuid4().hex
        now = time.time()
        db.execute(
            (
                "INSERT INTO sync_runs(id,config_id,config,state,dry_run,created,updated) VAL"
                "UES(?,?,?,'queued',?,?,?)"
            ),
            (key, identifier, bounded_json(config), int(dry_run), now, now),
        )
        return {"id": key, "state": "queued", "dry_run": dry_run}


def get_run(store: BusinessStore, identifier: str) -> dict[str, Any]:
    with store.journal.lock:
        row = store.journal.db.execute(
            "SELECT * FROM sync_runs WHERE id=?", (identifier,)
        ).fetchone()
        if not row:
            raise KeyError("Synchronization run not found")
        result = {key: row[key] for key in dict(row) if key != "lease_token"}
        for key in ("config", "plan", "stats"):
            result[key] = json.loads(result[key])
        result["conflicts"] = [
            {**dict(r), "body": json.loads(r["body"])}
            for r in store.journal.db.execute(
                "SELECT * FROM sync_conflicts WHERE sync_run=?", (identifier,)
            )
        ]
        return result


def apply_preview(store: BusinessStore, identifier: str) -> dict[str, Any]:
    with store.journal.transaction() as db:
        row = db.execute("SELECT * FROM sync_runs WHERE id=?", (identifier,)).fetchone()
        if not row:
            raise KeyError("Synchronization run not found")
        if row["state"] != "preview":
            raise ConflictError("Only an un-applied preview may be applied")
        if db.execute(
            (
                "SELECT id FROM sync_runs WHERE config_id=? AND state IN ('queued','running',"
                "'applying')"
            ),
            (row["config_id"],),
        ).fetchone():
            raise ConflictError("Another synchronization is active")
        db.execute(
            "UPDATE sync_runs SET state='applying',dry_run=0,lease_token=NULL,updated=? WHERE id=?",
            (time.time(), identifier),
        )
    return get_run(store, identifier)


def plan_records(
    config: dict[str, Any], left: list[dict[str, Any]], right: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    settings = SyncConfig.model_validate(
        {
            k: v
            for k, v in config.items()
            if k not in {"revision", "left_snapshot", "right_snapshot"}
        }
    )
    indexed = []
    for side, rows, key_path in [
        ("left", left, settings.left_key),
        ("right", right, settings.right_key),
    ]:
        indexed_values: dict[str, Any] = {}
        for record in rows:
            key = str(lookup(record["data"], key_path))
            if key in indexed_values:
                raise ValueError(f"Duplicate synchronization key in {side}: {key}")
            if not isinstance(record.get("version"), int):
                raise ValueError("Versioned record contract is required")
            indexed_values[key] = record
        indexed.append(indexed_values)
    changes: dict[tuple[str, str], dict[str, Any]] = {}
    conflicts = []
    for key in sorted(indexed[0].keys() | indexed[1].keys()):
        pair = {"left": indexed[0].get(key), "right": indexed[1].get(key)}
        for field in settings.fields:
            values: dict[str, Any] = {
                side: lookup(source_record["data"], getattr(field, side), None)
                if source_record
                else None
                for side, source_record in pair.items()
            }
            if canonical(values["left"]) == canonical(values["right"]):
                continue
            if field.owner == "manual" and all(pair.values()):
                conflicts.append(
                    {
                        "key": key,
                        "field": field.model_dump(),
                        "left": values["left"],
                        "right": values["right"],
                        "left_id": (pair["left"] or {})["id"],
                        "right_id": (pair["right"] or {})["id"],
                    }
                )
                continue
            source = (
                field.owner if field.owner != "manual" else ("left" if pair["left"] else "right")
            )
            if not pair[source]:
                source = "right" if source == "left" else "left"
            if values[source] is None:
                continue
            target = "right" if source == "left" else "left"
            target_record = pair[target]
            index = (target, key)
            if index not in changes:
                data = copy.deepcopy(target_record["data"]) if target_record else {}
                assign(data, settings.left_key if target == "left" else settings.right_key, key)
                changes[index] = {
                    "side": target,
                    "key": key,
                    "id": target_record["id"] if target_record else key,
                    "data": data,
                    "expected_version": target_record["version"] if target_record else 0,
                    "changes": [],
                    "applied": False,
                }
            assign(changes[index]["data"], getattr(field, target), values[source])
            changes[index]["changes"].append(
                {
                    "field": getattr(field, target),
                    "before": values[target],
                    "after": values[source],
                    "owner": source,
                }
            )
    return list(changes.values()), conflicts


class SyncRunner:
    def __init__(self, store: BusinessStore, actions: Actions, stop_event: asyncio.Event):
        self.store = store
        self.actions = actions
        self.stop_event = stop_event

    async def write(
        self, connection: dict[str, Any], request: dict[str, Any], key: str, case_id: str = ""
    ) -> ActionResult:
        from durable_engine.business.events import emit
        from durable_engine.business.execution import queue_action

        with self.store.journal.transaction() as db:
            accepted = queue_action(self.store, db, connection, request, key)
            identifier = accepted["deliveries"][0]["id"]
            if not accepted["duplicate"]:
                emit(
                    db,
                    "sync.queued",
                    {"delivery_id": identifier, "connection": connection["id"]},
                    case_id,
                    identifier="ingress:" + str(accepted["event_seq"]),
                )
        async with asyncio.timeout(75):
            while True:
                with self.store.journal.lock:
                    row = self.store.journal.db.execute(
                        "SELECT state,error FROM deliveries WHERE id=?", (identifier,)
                    ).fetchone()
                if row["state"] in {"failed", "uncertain", "succeeded"}:
                    return ActionResult(
                        "completed" if row["state"] == "succeeded" else row["state"],
                        error=row["error"] or "",
                    )
                await asyncio.sleep(0.05)

    async def read(
        self, connection: dict[str, Any], collection: str, key: str
    ) -> list[dict[str, Any]]:
        result = await self.actions.execute(
            connection, prepare(connection, "records.list", {"collection": collection}), key
        )
        if result.state != "completed":
            raise ValueError(result.error)
        if not isinstance(result.output, dict) or not isinstance(
            result.output.get("records"), list
        ):
            raise ValueError("Application must return a records array")
        if len(result.output["records"]) >= 1000:
            raise ValueError("Collection exceeds the local synchronization page limit")
        return list(result.output["records"])

    def claim(self) -> dict[str, Any] | None:
        now = time.time()
        with self.store.journal.transaction() as db:
            db.execute(
                (
                    "UPDATE sync_runs SET state=CASE WHEN plan='[]' THEN 'queued' ELSE 'apply"
                    "ing' END,lease_token=NULL WHERE state='running' AND lease_until<?"
                ),
                (now,),
            )
            row = db.execute(
                "SELECT * FROM sync_runs WHERE state IN ('queued','applying') ORDER BY cr"
                "eated LIMIT 1"
            ).fetchone()
            if not row:
                return None
            token = uuid.uuid4().hex
            db.execute(
                (
                    "UPDATE sync_runs SET state='running',lease_token=?,lease_until=?,updated"
                    "=? WHERE id=?"
                ),
                (token, now + 90, now, row["id"]),
            )
            return {
                **dict(row),
                "config": json.loads(row["config"]),
                "plan": json.loads(row["plan"]),
                "lease_token": token,
            }

    def save(self, job: dict[str, Any], **values: Any) -> bool:
        allowed = {"state", "plan", "stats", "error"}
        if not set(values) <= allowed:
            raise ValueError("Invalid synchronization update")
        assignments = ",".join(key + "=?" for key in values)
        parameters = [
            bounded_json(value) if key in {"plan", "stats"} else value
            for key, value in values.items()
        ]
        with self.store.journal.transaction() as db:
            return (
                db.execute(
                    "UPDATE sync_runs SET "
                    + assignments
                    + ",updated=? WHERE id=? AND lease_token=? AND lease_until>=?",
                    (*parameters, time.time(), job["id"], job["lease_token"], time.time()),
                ).rowcount
                == 1
            )

    async def execute(self, job: dict[str, Any]) -> None:
        config = job["config"]
        plan = job["plan"]
        conflicts: list[dict[str, Any]] = []
        if job["state"] == "queued":
            left = await self.read(
                config["left_snapshot"], config["left_collection"], job["id"] + ":read-left"
            )
            right = await self.read(
                config["right_snapshot"], config["right_collection"], job["id"] + ":read-right"
            )
            plan, conflicts = plan_records(config, left, right)
            with self.store.journal.transaction() as db:
                lease = db.execute(
                    "SELECT 1 FROM sync_runs WHERE id=? AND lease_token=? AND lease_until>=?",
                    (job["id"], job["lease_token"], time.time()),
                ).fetchone()
                if not lease:
                    return
                for item in conflicts:
                    case_id = create_case(
                        db,
                        "synchronization",
                        config["id"] + ":" + item["key"],
                        config["name"] + " · " + item["key"],
                        data={"sync": config["id"]},
                    )
                    identifier = digest(job["id"] + canonical(item))[:32]
                    db.execute(
                        (
                            "INSERT OR IGNORE INTO sync_conflicts VALUES(?,?,?,?, 'pending',N"
                            "ULL,NULL,'',?)"
                        ),
                        (identifier, job["id"], case_id, bounded_json(item), time.time()),
                    )
                    timeline(
                        db,
                        case_id,
                        "sync.conflict",
                        {
                            "sync_run": job["id"],
                            "conflict_id": identifier,
                            "field": item["field"],
                            "left": item["left"],
                            "right": item["right"],
                        },
                    )
            stats = {"updates": len(plan), "conflicts": len(conflicts), "applied": 0}
            if not self.save(job, plan=plan, stats=stats):
                return
            if job["dry_run"]:
                self.save(job, state="preview")
                return
        if job["dry_run"]:
            self.save(job, state="preview")
            return
        applied = 0
        for item in plan:
            if item["applied"]:
                applied += 1
                continue
            side = item["side"]
            connection = config[side + "_snapshot"]
            collection = config[side + "_collection"]
            request = prepare(
                connection,
                "records.put",
                {
                    "collection": collection,
                    "id": item["id"],
                    "data": item["data"],
                    "expected_version": item["expected_version"],
                },
            )
            result = await self.write(
                connection, request, digest(job["id"] + ":" + side + ":" + item["key"])
            )
            if result.state != "completed":
                self.save(
                    job,
                    state="attention",
                    plan=plan,
                    error=result.error or "Synchronization update needs inspection",
                )
                return
            item["applied"] = True
            applied += 1
            if not self.save(job, plan=plan):
                return
        with self.store.journal.lock:
            count = self.store.journal.db.execute(
                "SELECT COUNT(*) FROM sync_conflicts WHERE sync_run=? AND state='pending'",
                (job["id"],),
            ).fetchone()[0]
        self.save(
            job,
            state="conflicts" if count else "completed",
            stats={"updates": len(plan), "applied": applied, "conflicts": count},
        )

    async def resolve(self, identifier: str, side: str, note: str, actor: str) -> dict[str, Any]:
        if side not in {"left", "right"} or not note.strip():
            raise ValueError("Choose a source side and explain the resolution")
        with self.store.journal.transaction() as db:
            row = db.execute("SELECT * FROM sync_conflicts WHERE id=?", (identifier,)).fetchone()
            if not row:
                raise KeyError("Synchronization conflict not found")
            if row["state"] != "pending":
                raise ConflictError("Conflict has already changed")
            run = db.execute("SELECT * FROM sync_runs WHERE id=?", (row["sync_run"],)).fetchone()
            if run["state"] != "conflicts":
                raise ConflictError(
                    "Apply the preview and wait for updates before resolving differences"
                )
            config = json.loads(run["config"])
            item = json.loads(row["body"])
            db.execute(
                "UPDATE sync_conflicts SET state='resolving',actor=?,note=? WHERE id=?",
                (actor, note[:2000], identifier),
            )
        try:
            pair = {}
            for name in ("left", "right"):
                records = await self.read(
                    config[name + "_snapshot"], config[name + "_collection"], uuid.uuid4().hex
                )
                record = next((r for r in records if r["id"] == item[name + "_id"]), None)
                if record is None or canonical(
                    lookup(record["data"], item["field"][name], None)
                ) != canonical(item[name]):
                    raise ConflictError(
                        "Record changed since the conflict; generate a fresh preview"
                    )
                pair[name] = record
            target = "right" if side == "left" else "left"
            data = copy.deepcopy(pair[target]["data"])
            assign(data, item["field"][target], item[side])
            request = prepare(
                config[target + "_snapshot"],
                "records.put",
                {
                    "collection": config[target + "_collection"],
                    "id": pair[target]["id"],
                    "data": data,
                    "expected_version": pair[target]["version"],
                },
            )
            result = await self.write(
                config[target + "_snapshot"], request, "conflict:" + identifier, row["case_id"]
            )
            if result.state != "completed":
                raise ConflictError(result.error)
            with self.store.journal.transaction() as db:
                db.execute(
                    "UPDATE sync_conflicts SET state='resolved',decision=? WHERE id=?",
                    (side, identifier),
                )
                timeline(
                    db,
                    row["case_id"],
                    "sync.resolved",
                    {"conflict_id": identifier, "source": side, "note": note[:2000]},
                    actor,
                )
                if not db.execute(
                    "SELECT c.id FROM sync_conflicts c JOIN sync_runs r ON r.id=c.sync_run "
                    "WHERE c.case_id=? AND c.state!='resolved' AND r.state!='preview'",
                    (row["case_id"],),
                ).fetchone():
                    db.execute(
                        "UPDATE cases SET state='completed',updated=? WHERE id=?",
                        (time.time(), row["case_id"]),
                    )
                if not db.execute(
                    "SELECT id FROM sync_conflicts WHERE sync_run=? AND state!='resolved'",
                    (row["sync_run"],),
                ).fetchone():
                    db.execute(
                        "UPDATE sync_runs SET state='completed',updated=? WHERE id=?",
                        (time.time(), row["sync_run"]),
                    )
            return {"id": identifier, "state": "resolved"}
        except BaseException:
            with self.store.journal.transaction() as db:
                db.execute(
                    "UPDATE sync_conflicts SET state='pending' WHERE id=? AND state='resolving'",
                    (identifier,),
                )
            raise

    async def run(self) -> None:
        while not self.stop_event.is_set():
            for config in await asyncio.to_thread(self.store.definitions, "sync"):
                if config["enabled"] and config["interval_seconds"]:
                    with self.store.journal.lock:
                        last = self.store.journal.db.execute(
                            "SELECT MAX(created) FROM sync_runs WHERE config_id=?", (config["id"],)
                        ).fetchone()[0]
                    if not last or time.time() - last >= config["interval_seconds"]:
                        with contextlib.suppress(ConflictError):
                            await asyncio.to_thread(
                                begin, self.store, config["id"], False, "scheduler"
                            )
            job = await asyncio.to_thread(self.claim)
            if job:
                try:
                    await self.execute(job)
                except Exception as exc:
                    self.save(job, state="attention", error=str(exc)[:2000])
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), 0.25)
