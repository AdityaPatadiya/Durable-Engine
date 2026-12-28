"""Local platform commands. No service registration or remote publication."""

from __future__ import annotations

import asyncio
import json
import os
import signal
from pathlib import Path

import click

DEFAULT_DATA = "output/dashboard"
DEFAULT_JOURNAL = "output/dashboard/platform"


@click.command("serve")
@click.option("--host", default="127.0.0.1", show_default=True)
@click.option("--port", default=8088, type=click.IntRange(1, 65535), show_default=True)
@click.option(
    "--data-dir", default=DEFAULT_DATA, type=click.Path(path_type=Path), show_default=True
)
@click.option(
    "--no-worker", is_flag=True, help="Accept events and run workers in separate processes."
)
def serve(host: str, port: int, data_dir: Path, no_worker: bool) -> None:
    """Start the dashboard, durable API and delivery workers (zero external services)."""
    from aiohttp import web

    from durable_engine.dashboard.server import create_app

    if host not in {"localhost", "127.0.0.1", "::1"} and not os.environ.get("DURABLE_ENGINE_TOKEN"):
        raise click.ClickException(
            "Set DURABLE_ENGINE_TOKEN before binding the platform beyond loopback"
        )
    web.run_app(create_app(data_dir, durable_worker=not no_worker), host=host, port=port)


@click.command("worker")
@click.option(
    "--data-dir", default=DEFAULT_JOURNAL, type=click.Path(path_type=Path), show_default=True
)
@click.option("--concurrency", default=8, type=click.IntRange(1, 64))
@click.option(
    "--drain", is_flag=True, help="Exit after all pending work is completed (bounded by timeout)."
)
@click.option("--timeout", default=30.0, type=click.FloatRange(min=0.1, max=3600))
@click.option("--lab-crash-after-send", is_flag=True, hidden=True)
def worker(
    data_dir: Path, concurrency: int, drain: bool, timeout: float, lab_crash_after_send: bool
) -> None:
    """Attach another worker to a journal on this host."""
    from durable_engine.durable.store import Journal
    from durable_engine.durable.worker import Worker

    if lab_crash_after_send and (
        os.environ.get("DURABLE_ENGINE_LAB") != "1" or not (data_dir / ".lab-isolated").exists()
    ):
        raise click.ClickException("Crash injection requires an isolated failure-lab directory")
    journal = Journal(data_dir)

    async def run() -> None:
        from durable_engine.business.runner import BusinessRunner
        from durable_engine.business.store import BusinessStore

        delivery_worker = Worker(journal, concurrency, fault_after_send=lab_crash_after_send)
        business_worker = BusinessRunner(BusinessStore(journal))
        business_task = asyncio.create_task(business_worker.run())
        deliveries = asyncio.create_task(delivery_worker.run())

        def stop() -> None:
            delivery_worker.stop()
            business_worker.stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(sig, stop)
        try:
            if drain:
                async with asyncio.timeout(timeout):
                    while True:
                        if deliveries.done():
                            await deliveries
                        if business_task.done():
                            await business_task
                        with journal.lock:
                            pending = journal.db.execute(
                                "SELECT COUNT(*) FROM deliveries WHERE state IN "
                                "('pending','inflight','retry')"
                            ).fetchone()[0]
                            pending += journal.db.execute(
                                "SELECT COUNT(*) FROM event_routes WHERE state='pending'"
                            ).fetchone()[0]
                            pending += journal.db.execute(
                                "SELECT COUNT(*) FROM workflow_steps s JOIN workflow_runs r "
                                "ON r.id=s.run_id "
                                "WHERE s.state IN "
                                "('running','waiting_delivery','waiting_timer') OR "
                                "(s.state='pending' AND (r.state!='rejected' OR "
                                "s.kind='compensation') AND NOT EXISTS "
                                "(SELECT 1 FROM json_each(s.node,'$.depends_on') dep JOIN "
                                "workflow_steps p "
                                "ON p.run_id=s.run_id AND p.id=dep.value WHERE p.state NOT IN "
                                "('completed','skipped') "
                                "AND NOT (s.kind='compensation' AND p.state IN "
                                "('failed','rejected')))) OR "
                                "(s.state='waiting_child' AND EXISTS (SELECT 1 FROM "
                                "child_runs c JOIN workflow_runs x "
                                "ON c.child=x.id WHERE c.run_id=s.run_id AND c.step=s.id AND "
                                "x.state IN ('completed','rejected')))"
                            ).fetchone()[0]
                            pending += journal.db.execute(
                                "SELECT COUNT(*) FROM sync_runs "
                                "WHERE state IN ('queued','running','applying')"
                            ).fetchone()[0]
                            pending += journal.db.execute(
                                "SELECT COUNT(*) FROM file_runs WHERE finished IS NULL"
                            ).fetchone()[0]
                        if not pending:
                            break
                        await asyncio.sleep(0.1)
                    click.echo(json.dumps(journal.summary(), indent=2))
            else:
                await asyncio.gather(deliveries, business_task)
        finally:
            stop()
            await asyncio.gather(deliveries, business_task, return_exceptions=True)

    try:
        asyncio.run(run())
    except TimeoutError as exc:
        raise click.ClickException(
            "Drain timed out; unfinished deliveries remain in the journal"
        ) from exc
    finally:
        journal.close()


@click.command("pipeline")
@click.argument("config", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--data-dir", default=DEFAULT_JOURNAL, type=click.Path(path_type=Path), show_default=True
)
def pipeline(config: Path, data_dir: Path) -> None:
    """Install a versioned pipeline from a local JSON or YAML configuration."""
    import yaml

    from durable_engine.durable.models import Pipeline
    from durable_engine.durable.store import Journal

    journal = Journal(data_dir)
    try:
        result = journal.put_pipeline(Pipeline.model_validate(yaml.safe_load(config.read_text())))
        click.echo(json.dumps(result, indent=2))
    finally:
        journal.close()


@click.command("ingest-file")
@click.argument("path", type=click.Path(exists=True, path_type=Path))
@click.option("--pipeline", "pipeline_id", default="local-demo")
@click.option(
    "--data-dir", default=DEFAULT_JOURNAL, type=click.Path(path_type=Path), show_default=True
)
@click.option(
    "--format",
    "file_type",
    type=click.Choice(["auto", "csv", "jsonl", "fixed_width"]),
    default="auto",
)
@click.option("--columns", default="", help="Fixed widths, e.g. sku:12,quantity:4")
@click.option("--event-type", default="file.record")
def ingest(
    path: Path, pipeline_id: str, data_dir: Path, file_type: str, columns: str, event_type: str
) -> None:
    """Persist a streaming file import with resumable, content-based checkpoints."""
    from durable_engine.business.store import BusinessStore
    from durable_engine.durable.bridges import ingest_file
    from durable_engine.durable.store import Journal

    journal = Journal(data_dir)
    try:
        BusinessStore(journal)
        click.echo(
            json.dumps(
                ingest_file(
                    journal, pipeline_id, path, file_type, columns=columns, event_type=event_type
                ),
                indent=2,
            )
        )
    finally:
        journal.close()


@click.command("verify")
@click.option(
    "--data-dir", default=DEFAULT_JOURNAL, type=click.Path(path_type=Path), show_default=True
)
def verify(data_dir: Path) -> None:
    """Check SQLite integrity, immutable payload hashes and the local audit chain."""
    from durable_engine.durable.store import Journal

    journal = Journal(data_dir)
    try:
        result = journal.verify()
        click.echo(json.dumps(result, indent=2))
        if not result["ok"]:
            raise click.ClickException("Integrity verification failed")
    finally:
        journal.close()


@click.command("audit")
@click.argument("register", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.option("--company-gstin", default="", help="Your GSTIN, to check IGST against CGST/SGST.")
@click.option("--company-name", default="", help="Name shown on the report.")
@click.option(
    "--report",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Write a printable HTML report to this file.",
)
@click.option(
    "--csv", "csv_path", type=click.Path(dir_okay=False, path_type=Path), help="Write findings CSV."
)
def audit_register(
    register: Path,
    company_gstin: str,
    company_name: str,
    report: Path | None,
    csv_path: Path | None,
) -> None:
    """Audit a purchase register (.xlsx or CSV) for repeated bills and GST problems."""
    from durable_engine.business import audit

    if register.stat().st_size > audit.MAX_FILE:
        raise click.ClickException("The register exceeds 10 MiB")
    try:
        result = audit.run(
            register.read_bytes(),
            register.name,
            company_gstin=company_gstin,
            company_name=company_name,
        )
    except audit.AuditError as error:
        raise click.ClickException(str(error)) from error
    s = result["summary"]
    click.echo(
        f"{s['rows_checked']:,} entries from {s['suppliers']:,} suppliers "
        f"({audit.inr(s['purchase_value'])}), {s['period_from']} to {s['period_to']}"
    )
    click.echo(
        f"Likely at risk: {audit.inr(s['likely_at_risk'])} ({s['findings']['high']} findings)"
    )
    click.echo(
        f"Worth checking: {audit.inr(s['worth_checking'])} ({s['findings']['medium']} findings)"
    )
    for note in result["notes"]:
        click.echo("Note: " + note)
    for finding in result["findings"]:
        amount = audit.inr(finding["amount"]) if finding["amount"] else "-"
        click.echo(
            f"  [{finding['level']}] {amount:>12}  {finding['supplier']}: {finding['detail']}"
        )
    if report:
        report.write_text(audit.report_html(result), encoding="utf-8")
        click.echo(f"Report: {report}")
    if csv_path:
        csv_path.write_text(audit.findings_csv(result), encoding="utf-8", newline="")
        click.echo(f"Findings CSV: {csv_path}")


@click.command("lab")
@click.option("--output", default="output/platform/experiments", type=click.Path(path_type=Path))
def lab(output: Path) -> None:
    """Run real process-crash and lost-acknowledgement experiments in isolated storage."""
    from durable_engine.durable.lab import run_lab

    result = asyncio.run(run_lab(output))
    click.echo(json.dumps(result, indent=2))
    if not result["ok"]:
        raise click.ClickException("A failure experiment did not satisfy its assertions")


@click.command("bridge-intellifim")
@click.option("--bootstrap", default="127.0.0.1:9094", show_default=True)
@click.option("--url", default="http://127.0.0.1:8088", show_default=True)
@click.option("--pipeline", "pipeline_id", default="intellifim")
@click.option("--group", default="durable-engine-intellifim-v1", show_default=True)
@click.option("--topic", "topics", multiple=True, default=("events.normalized",))
@click.option("--limit", default=0, type=click.IntRange(min=0))
@click.option(
    "--validate-schema",
    is_flag=True,
    help="Validate against the installed intellifim-schemas package.",
)
def bridge(
    bootstrap: str,
    url: str,
    pipeline_id: str,
    group: str,
    topics: tuple[str, ...],
    limit: int,
    validate_schema: bool,
) -> None:
    """Consume IntelliFIM Kafka events, commit offsets AFTER engine durable acceptance."""
    from durable_engine.durable.bridges import bridge_intellifim

    try:
        count = asyncio.run(
            bridge_intellifim(
                bootstrap,
                url,
                pipeline_id,
                group,
                list(topics),
                os.environ.get("DURABLE_ENGINE_TOKEN", ""),
                limit,
                validate_schema,
            )
        )
    except Exception as exc:
        raise click.ClickException(
            f"Bridge stopped without acknowledging the failed source event: {type(exc).__name__}"
        ) from exc
    click.echo(f"Durably accepted {count} IntelliFIM events")


def register(main: click.Group) -> None:
    for command in (serve, worker, pipeline, ingest, verify, audit_register, lab, bridge):
        main.add_command(command)
