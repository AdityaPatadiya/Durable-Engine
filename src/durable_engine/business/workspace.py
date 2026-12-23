"""Read models for the workspace activity feed, topology and event explorer."""

from __future__ import annotations

import json
import time
from typing import Any

from durable_engine.durable.store import Journal


def activity(journal: Journal, kind: str, offset: int, limit: int = 40) -> dict[str, Any]:
    with journal.lock:
        rows = journal.db.execute(
            """
            SELECT * FROM (
            SELECT 'workflow' kind,id,workflow name,state,updated at,case_id FROM workflow_runs
            UNION ALL SELECT 'file',id,json_extract(metadata,'$.name'),state,
                COALESCE(finished,started),'' FROM file_runs
            UNION ALL SELECT 'sync',id,config_id,state,updated,'' FROM sync_runs
            UNION ALL SELECT 'delivery',id,destination,state,updated,'' FROM deliveries
            ) WHERE (?='' OR kind=?)
            ORDER BY at DESC,kind,id LIMIT ? OFFSET ?
        """,
            (kind, kind, limit + 1, offset),
        ).fetchall()
        return {"items": [dict(r) for r in rows[:limit]], "more": len(rows) > limit}


def overview(journal: Journal) -> dict[str, Any]:
    with journal.lock:
        db = journal.db
        pipelines = [
            {
                "id": p["id"],
                "name": p["name"],
                "enabled": p["enabled"],
                "destinations": [
                    {"name": d["name"], "kind": d["kind"], "format": d["format"]}
                    for d in p["destinations"]
                ],
            }
            for p in journal.pipelines()
        ]
        now = time.time()
        hourly = [[0, 0] for _ in range(24)]
        for r in db.execute(
            """SELECT CAST((?-updated)/3600 AS INTEGER) hour,state,COUNT(*) n
            FROM deliveries WHERE updated>? AND updated<=? GROUP BY hour,state""",
            (now, now - 86400, now),
        ):
            if r["state"] in ("succeeded", "failed", "uncertain"):
                hourly[23 - r["hour"]][int(r["state"] != "succeeded")] += r["n"]
        return {
            "activity": activity(journal, "", 0, 6)["items"],
            "pipelines": pipelines,
            "hourly": hourly,
            "delivery_counts": journal.summary()["deliveries"],
            "event_count": db.execute("SELECT COUNT(*) FROM event_outbox").fetchone()[0],
            "route_counts": dict(
                db.execute("SELECT state,COUNT(*) FROM event_routes GROUP BY state")
            ),
            "run_counts": dict(
                db.execute("SELECT state,COUNT(*) FROM workflow_runs GROUP BY state")
            ),
            "file_count": db.execute("SELECT COUNT(*) FROM file_runs").fetchone()[0],
            "open_requests": [
                dict(r)
                for r in db.execute("""
                SELECT r.id,r.title,r.case_id,r.partner_id,r.po_number reference,r.created,
                    COALESCE(json_extract(p.body,'$.id'),'invoice') profile
                FROM document_requests r LEFT JOIN request_profiles p ON r.id=p.request_id
                WHERE r.state='open' ORDER BY r.created DESC LIMIT 100""")
            ],
        }


def explore(journal: Journal, query: str, source: str, state: str, before: int) -> dict[str, Any]:
    with journal.lock:
        rows = journal.db.execute(
            """
          SELECT e.rowid cursor,e.id,e.type,e.source,e.created,e.case_id,e.run_id,e.step,
            (SELECT group_concat(r.state) FROM event_routes r WHERE r.event_id=e.id) states
          FROM event_outbox e WHERE e.rowid<? AND (?='' OR e.source=?)
          AND (?='' OR EXISTS(SELECT 1 FROM event_routes r WHERE r.event_id=e.id AND r.state=?))
          AND (?='' OR instr(lower(e.type||' '||e.id||' '||e.case_id||' '||e.run_id||' '||e.body),
              lower(?))>0)
          ORDER BY e.rowid DESC LIMIT 41""",
            (before or 2**63 - 1, source, source, state, state, query, query),
        ).fetchall()
        return {
            "items": [dict(row) for row in rows[:40]],
            "next": rows[39]["cursor"] if len(rows) > 40 else 0,
        }


def trace(journal: Journal, key: str) -> dict[str, Any]:
    with journal.lock:
        db = journal.db
        row = db.execute(
            """SELECT e.*,r.parent,r.path FROM event_outbox e
            JOIN event_relationships r ON e.id=r.event_id WHERE e.id=?""",
            (key,),
        ).fetchone()
        if not row:
            raise KeyError("Event not found")
        children = db.execute(
            """SELECT e.id,e.type,e.created FROM event_relationships r
            JOIN event_outbox e ON e.id=r.event_id WHERE r.parent=? ORDER BY e.created LIMIT 100""",
            (key,),
        )
        routes = db.execute("SELECT * FROM event_routes WHERE event_id=?", (key,))
        seq = int(key[8:]) if key.startswith("ingress:") else -1
        file = db.execute(
            "SELECT run_id,position FROM file_rows WHERE event_seq=?", (seq,)
        ).fetchone()
        runs = db.execute(
            """SELECT w.id,w.workflow,w.state,w.case_id FROM workflow_runs w
          JOIN run_causes c ON c.run_id=w.id WHERE c.event_id=? ORDER BY w.created""",
            (key,),
        )
        body = json.loads(row["body"])
        deliveries = db.execute(
            """SELECT id,destination,attempts,state,error FROM deliveries
            WHERE event_seq=? OR id=? OR id IN (
              SELECT delivery_id FROM workflow_deliveries WHERE event_id=?)""",
            (
                seq,
                body["data"].get("delivery_id", "")
                if row["source"] == "internal"
                and row["type"].startswith("delivery.")
                and isinstance(body["data"].get("delivery_id"), str)
                else "",
                key,
            ),
        )
        return {
            **dict(row),
            "body": body,
            "file": dict(file) if file else None,
            "runs": [dict(run) for run in runs],
            "path": json.loads(row["path"]),
            "children": [dict(r) for r in children],
            "routes": [
                {**dict(r), "config": json.loads(r["config"]), "result": json.loads(r["result"])}
                for r in routes
            ],
            "deliveries": [dict(r) for r in deliveries],
        }
