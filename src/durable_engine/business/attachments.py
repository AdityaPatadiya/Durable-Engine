"""Opt-in feedback connections for the two independent source applications."""

from __future__ import annotations

import os
import re
from typing import Any

from durable_engine.business.events import save_subscription
from durable_engine.business.store import BusinessStore
from durable_engine.durable.models import Destination, Pipeline
from durable_engine.durable.store import ConflictError

PROJECTS = {"intellifim": "IntelliFIM", "provenanceguard": "ProvenanceGuard"}


def status() -> list[dict[str, Any]]:
    return [
        {
            "id": k,
            "name": name,
            "configured": all(os.getenv(k.upper() + "_REVIEW_" + v) for v in ("URL", "TOKEN")),
        }
        for k, name in PROJECTS.items()
    ]


def connect(store: BusinessStore, project: str, partner: str, actor: str) -> dict[str, Any]:
    if (
        project not in PROJECTS
        or not isinstance(partner, str)
        or not re.fullmatch(r"[A-Za-z0-9_.@-]{1,100}", partner.strip())
    ):
        raise ValueError("Select a project and a reviewing partner")
    name = PROJECTS[project]
    env = project.upper() + "_REVIEW_"
    if not os.getenv(env + "URL") or not os.getenv(env + "TOKEN"):
        raise ValueError(f"Set {env}URL and {env}TOKEN on the engine first")
    source = project + "-review"
    target = project + "-decision"
    security = project == "intellifim"
    field = "host_id" if security else "pallet_id"
    ref = "{{input." + field + "}}"
    if security and store.get("connection", "local-ticketing")["kind"] != "local":
        raise ConflictError("This integration needs local ticketing")
    if any(
        p["id"] == source and any(d["kind"] != "sqlite" for d in p["destinations"])
        for p in store.journal.pipelines()
    ):
        raise ConflictError("Review pipeline name is already in use")
    operations = (
        {"review.open": "/investigations/open", "review.close": "/investigations/close"}
        if security
        else {"review.pallet": "/api/inspections"}
    )
    store.put(
        "connection",
        {
            "id": target,
            "name": name + " review API",
            "kind": "http",
            "base_url": os.environ[env + "URL"],
            "token_env": env + "TOKEN",
            "operations": {
                k: {"path": path, "idempotency": "key"} for k, path in operations.items()
            },
        },
        actor,
    )
    if source not in {p["id"] for p in store.journal.pipelines()}:
        store.journal.put_pipeline(
            Pipeline(
                id=source,
                name=name + " review input",
                destinations=[Destination(name="archive", kind="sqlite")],
            )
        )
    steps: list[dict[str, Any]] = []

    def add(key: str, label: str, kind: str, **attrs: Any) -> None:
        steps.append(
            {
                "id": key,
                "kind": kind,
                "name": label,
                "depends_on": [steps[-1]["id"]] if steps else [],
                **attrs,
            }
        )

    common = {field: ref, "event_id": "{{input.event_id}}", "run_id": "{{run.id}}"}
    if security:
        add(
            "ticket",
            "Open local investigation ticket",
            "action",
            connection="local-ticketing",
            operation="ticket.create",
            inputs={"title": "Investigate " + ref, "description": "{{input.event_id}}"},
        )
        common["ticket_id"] = "{{steps.ticket.ticket_id}}"
        add(
            "open",
            "Open investigation in IntelliFIM",
            "action",
            connection=target,
            operation="review.open",
            inputs=dict(common),
            max_attempts=10,
        )
    profile = "investigation-report" if security else "inspection-report"
    add(
        "report", "Request " + profile.replace("-", " "), "document", profile=profile, po_number=ref
    )
    decision = "verdict" if security else "decision"
    value = "{{steps.report." + decision + "}}"
    add("manager", "Manager review", "approval", title="Review " + ref + " / " + value)
    payload = {
        **common,
        decision: value,
        "document_id": "{{steps.report.document_id}}",
        "reviewer": "{{steps.manager.reviewer}}",
    }
    add(
        "confirm",
        "Confirm decision with " + name,
        "action",
        connection=target,
        operation="review.close" if security else "review.pallet",
        inputs=payload,
    )
    if security:
        add(
            "close",
            "Close local investigation ticket",
            "action",
            connection="local-ticketing",
            operation="ticket.close",
            inputs={"ticket_id": common["ticket_id"], "verdict": value},
        )
    add(
        "publish",
        "Publish confirmed result",
        "publish",
        event_type="security.reviewed" if security else "shipment.reviewed",
        inputs={**payload, "receipt": "{{steps.confirm}}"},
    )
    store.put(
        "workflow",
        {
            "id": source,
            "name": name + " · Live review",
            "category": source,
            "case_key": "{{input.event_id}}",
            "case_title": name + " · " + ref,
            "steps": steps,
            "input_schema": {
                "type": "object",
                "required": [field, "event_id", "partner_id"],
                "properties": {
                    k: {"type": "string", "minLength": 1} for k in [field, "event_id", "partner_id"]
                },
            },
        },
        actor,
    )
    return save_subscription(
        store,
        {
            "id": source,
            "source": source,
            "kind": "workflow",
            "target": source,
            "pattern": "intellifim.events.normalized" if security else "provenanceguard.alert.*",
            "inputs": {
                field: "{{data." + field + "}}",
                "event_id": "{{event.id}}",
                "partner_id": partner.strip(),
            },
        },
        actor,
    )
