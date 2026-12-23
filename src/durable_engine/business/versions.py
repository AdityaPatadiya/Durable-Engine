"""Compare upload snapshots separately from the optimistic review counter."""

from __future__ import annotations

import json
import sqlite3
from decimal import Decimal, InvalidOperation
from typing import Any


def keyed(lines: Any) -> bool:
    return (
        isinstance(lines, list)
        and all(isinstance(line, dict) and isinstance(line.get("sku"), str) for line in lines)
        and len({line["sku"] for line in lines}) == len(lines)
    )


def changes(before: dict[str, Any], after: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    missing = object()

    def visit(path: list[str], left: Any, right: Any) -> None:
        if isinstance(left, dict) and isinstance(right, dict):
            for name in sorted(left.keys() | right.keys()):
                visit([*path, name], left.get(name, missing), right.get(name, missing))
            return
        if path == ["items"] and keyed(left) and keyed(right):
            visit(path, {item["sku"]: item for item in left}, {item["sku"]: item for item in right})
            return
        if left == right and type(left) is type(right):
            return
        if path[-1] in ("quantity", "unit_price", "total"):
            try:
                if Decimal(str(left)) == Decimal(str(right)):
                    return
            except InvalidOperation:
                pass
        result.append(
            {
                "path": path,
                "kind": "added"
                if left is missing
                else "removed"
                if right is missing
                else "changed",
                "before": None if left is missing else left,
                "after": None if right is missing else right,
            }
        )

    visit([], before, after)
    return result


def compare(db: sqlite3.Connection, identifier: str, baseline: str = "") -> dict[str, Any]:
    versions = [
        dict(row)
        for row in db.execute(
            """
      SELECT d.id,d.filename,d.state,d.created,d.updated,d.sha256,d.actor,d.note,
             s.original_available FROM document_submissions s JOIN documents d ON d.id=s.document_id
      WHERE s.series=(SELECT series FROM document_submissions WHERE document_id=?)
      ORDER BY d.rowid""",
            (identifier,),
        )
    ]
    ids = [r["id"] for r in versions]
    if identifier not in ids or baseline and baseline not in ids:
        raise KeyError("No matching submission in this document history")
    index = ids.index(identifier)
    if not baseline and index:
        baseline = ids[index - 1]

    def fields(key: str) -> sqlite3.Row:
        row = db.execute(
            """SELECT s.original,d.extracted FROM document_submissions s
          JOIN documents d ON d.id=s.document_id WHERE d.id=?""",
            (key,),
        ).fetchone()
        assert isinstance(row, sqlite3.Row)
        return row

    current = fields(identifier)
    original = json.loads(current["original"])
    return {
        "versions": versions,
        "current": identifier,
        "baseline": baseline,
        "changes": changes(json.loads(fields(baseline)["original"]), original) if baseline else [],
        "review_changes": changes(original, json.loads(current["extracted"])),
    }
