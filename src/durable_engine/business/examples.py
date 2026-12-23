"""Explicitly installed, workspace-local demonstration workflows."""

from __future__ import annotations

from typing import Any

from durable_engine.business.store import BusinessStore
from durable_engine.durable.models import Destination, Pipeline
from durable_engine.durable.store import ConflictError


def install(store: BusinessStore, actor: str) -> dict[str, Any]:
    pipelines = {
        "demo-sensors": ["pallet-archive"],
        "demo-security": ["security-archive"],
        "demo-shipment-feedback": ["warehouse", "carrier", "customer", "provenance-feedback"],
        "demo-investigation-feedback": ["compliance", "security-team", "intellifim-feedback"],
    }
    flows: list[dict[str, Any]] = []
    for shipment in (True, False):
        source = "demo-sensors" if shipment else "demo-security"
        target = "demo-shipment-feedback" if shipment else "demo-investigation-feedback"
        profile = "inspection-report" if shipment else "investigation-report"
        field = "pallet_id" if shipment else "host_id"
        ref = "{{input." + field + "}}"
        event_type = "shipment.reviewed" if shipment else "security.reviewed"
        steps: list[dict[str, Any]] = []

        def add(
            identifier: str,
            name: str,
            kind: str,
            steps: list[dict[str, Any]] = steps,
            **kwargs: Any,
        ) -> None:
            steps.append(
                {
                    "id": identifier,
                    "name": name,
                    "kind": kind,
                    "depends_on": [steps[-1]["id"]] if steps else [],
                    **kwargs,
                }
            )

        add(
            "alert",
            "Receive alert",
            "trigger",
            pipeline=source,
            event_type="provenanceguard.alert.*" if shipment else "intellifim.events.normalized",
        )
        if not shipment:
            add(
                "ticket",
                "Create investigation ticket",
                "action",
                connection="local-ticketing",
                operation="ticket.create",
                inputs={"title": "Investigate " + ref, "description": "{{input}}"},
            )
        add(
            "report",
            "Request " + profile.replace("-", " "),
            "document",
            profile=profile,
            po_number=ref,
        )
        add(
            "manager",
            "Manager review",
            "approval",
            title="Review "
            + ref
            + " / {{steps.report."
            + ("decision" if shipment else "verdict")
            + "}}",
        )
        data = {
            field: ref,
            "document_id": "{{steps.report.document_id}}",
            "partner_id": "{{input.partner_id}}",
        }
        if shipment:
            data["decision"] = "{{steps.report.decision}}"
            add(
                "instruction",
                "Record hold or release",
                "action",
                connection="local-logistics",
                operation="shipment.decision",
                inputs={
                    "pallet_id": ref,
                    "decision": data["decision"],
                    "reason": "Approved inspection",
                },
            )
            data["instruction_id"] = "{{steps.instruction.instruction_id}}"
            data["status"] = "{{steps.instruction.status}}"
        else:
            data.update(
                {"ticket_id": "{{steps.ticket.ticket_id}}", "verdict": "{{steps.report.verdict}}"}
            )
        add("publish", "Publish decision", "publish", event_type=event_type, inputs=data)
        add(
            "feedback",
            "Deliver decision and wait for receipts",
            "fanout",
            pipeline=target,
            event_type=event_type,
            inputs=data,
        )
        flows.append(
            {
                "id": "demo-inspection" if shipment else "demo-investigation",
                "name": "ProvenanceGuard · Shipment inspection"
                if shipment
                else "IntelliFIM · Incident investigation",
                "category": "shipment" if shipment else "security",
                "case_key": ref,
                "case_title": "Review " + ref,
                "sample_input": {
                    field: "PALLET_001" if shipment else "HOST_001",
                    "partner_id": "demo-partner",
                },
                "input_schema": {
                    "type": "object",
                    "required": [field, "partner_id"],
                    "properties": {
                        k: {"type": "string", "minLength": 1} for k in [field, "partner_id"]
                    },
                },
                "steps": steps,
            }
        )
    existing = {item["id"] for item in store.journal.pipelines()}
    for name in ("local-ticketing", "local-logistics"):
        if store.get("connection", name)["kind"] != "local":
            raise ConflictError("Examples require local ticketing and logistics")
    for name in pipelines:
        if name not in existing:
            store.journal.put_pipeline(
                Pipeline(
                    id=name,
                    name=name.replace("-", " ").title(),
                    destinations=[
                        Destination(name=dest, kind="sqlite") for dest in pipelines[name]
                    ],
                )
            )
        elif any(
            d["kind"] != "sqlite"
            for p in store.journal.pipelines()
            if p["id"] == name
            for d in p["destinations"]
        ):
            raise ConflictError("Example pipeline already uses external destinations")
    installed = {item["id"] for item in store.definitions("workflow")}
    for workflow in flows:
        if workflow["id"] not in installed:
            store.put("workflow", workflow, actor)
    return {"workflows": [w["id"] for w in flows], "pipelines": list(pipelines)}
