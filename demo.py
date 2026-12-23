"""Run ticket triage and incident enrichment and print the support handoffs."""

import argparse
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import duckdb
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from lib import (
    DuckDBAI,
    NodeResponse,
    ResponseStore,
    Run,
    SqlMacros,
    load_model_profile,
    load_workflow,
)
from setup_demo import DEFAULT_DB, INFERENCE_TABLE, init_database

ROOT = Path(__file__).resolve().parent
MODEL_CONFIG = ROOT / "config" / "models.yaml"
DEFAULT_DAG = ROOT / "workflows" / "support_tickets.yaml"
MACROS = ROOT / "sql" / "support_macros.sql"
INCIDENT_DAG = ROOT / "workflows" / "support_incidents.yaml"


def prepare_ticket_input(
    db: duckdb.DuckDBPyConnection, ticket_ids: str | list[str] | None
) -> None:
    selected = [ticket_ids] if isinstance(ticket_ids, str) else ticket_ids
    db.execute(
        """
        CREATE OR REPLACE TEMP TABLE support_ticket_scope AS
        SELECT t.ticket_id, labels.expected_team
        FROM support_tickets AS t LEFT JOIN support_ticket_labels AS labels USING (ticket_id)
        WHERE ?::VARCHAR[] IS NULL OR list_contains(?::VARCHAR[], t.ticket_id)
        """,
        [selected, selected],
    )
    if selected:
        missing = db.execute(
            """
            SELECT unnest(?::VARCHAR[]) AS ticket_id
            EXCEPT SELECT ticket_id FROM support_ticket_scope
            ORDER BY ticket_id
            """,
            [selected],
        ).fetchall()
        if missing:
            raise ValueError(
                f"Unknown ticket IDs: {', '.join(ticket_id for (ticket_id,) in missing)}"
            )
    if not db.sql("SELECT 1 FROM support_ticket_scope LIMIT 1").fetchall():
        raise ValueError("No tickets selected from the database")
    db.execute("""
        CREATE OR REPLACE TEMP TABLE support_ticket_input AS
        SELECT t.ticket_id AS row_id, t.account, t.subject, t.message,
               t.business_impact, t.latest_update
        FROM support_tickets AS t JOIN support_ticket_scope AS scope USING (ticket_id)
    """)


def prepare_handoffs(db: duckdb.DuckDBPyConnection, run: Run) -> None:
    db.execute(
        """
        CREATE OR REPLACE TEMP TABLE support_handoffs AS
        SELECT ticket_id AS row_id, * EXCLUDE (ticket_id)
        FROM ticket_handoff_rows() WHERE run_id = ?
        """,
        [run.run_id],
    )


def prepare_incident_input(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("""
        CREATE OR REPLACE TEMP TABLE support_incident_input AS
        SELECT ticket.row_id, ticket.subject, ticket.message, ticket.latest_update,
               incident.incident_id AS candidate_incident, incident.component,
               incident.symptom, incident.error_code, incident.verified_update
        FROM support_ticket_input AS ticket
        JOIN support_handoffs AS handoff USING (row_id)
        LEFT JOIN (
            SELECT * FROM support_incidents WHERE status IN ('investigating', 'monitoring')
            QUALIFY row_number() OVER (PARTITION BY team ORDER BY opened_at DESC, incident_id) = 1
        ) AS incident ON incident.team = handoff.assigned_team
    """)


def run_dags(
    db: duckdb.DuckDBPyConnection, models: SqlMacros | DuckDBAI, profile: str
) -> tuple[Run, Run]:
    writer = ResponseStore(db, INFERENCE_TABLE).writer(profile)
    triage = load_workflow(DEFAULT_DAG, models, db=db).run(db, on_response=writer)
    prepare_handoffs(db, triage)
    prepare_incident_input(db)

    def write_incident_response(output: NodeResponse) -> None:
        context = {**(output.context or {}), "triage_run_id": triage.run_id}
        writer(replace(output, context=context))

    incidents = load_workflow(INCIDENT_DAG, models, db=db).run(
        db, on_response=write_incident_response
    )
    return triage, incidents


def configure_models(
    db: duckdb.DuckDBPyConnection, args
) -> tuple[str, str, SqlMacros | DuckDBAI]:
    if not args.live and args.profile is None:
        macros = MACROS.read_bytes()
        db.execute(macros.decode("utf-8"))
        return "offline", "Offline SQL baseline", SqlMacros(sha256(macros).hexdigest())

    name, backend = load_model_profile(args.model_config, args.profile)
    decision = replace(
        backend.decision,
        **{
            key: value
            for key, value in {
                "provider": args.decision_provider,
                "model": args.decision_model,
            }.items()
            if value is not None
        },
    )
    structured_output = replace(
        backend.record,
        **{
            key: value
            for key, value in {
                "provider": args.structured_output_provider,
                "model": args.structured_output_model,
            }.items()
            if value is not None
        },
    )
    db.execute("INSTALL ai FROM community")
    db.execute("LOAD ai")
    db.execute("SET duckdb_ai_max_concurrent_requests = 10")
    description = (
        f"Live profile {name} · decisions {decision.provider}/{decision.model} "
        f"({backend.decision_mode}) · structured output "
        f"{structured_output.provider}/{structured_output.model}"
    )
    return name, description, replace(
        backend, decision=decision, record=structured_output
    )


QUEUE_COLORS = {
    "Billing": "cyan",
    "Identity & Access": "blue",
    "Integrations": "magenta",
    "Manual Triage": "yellow",
    "Platform Reliability": "green",
}
PRIORITY_COLORS = {"P1": "red", "P2": "yellow", "P3": "cyan", "P4": "dim"}


def print_handoffs(
    console: Console, db: duckdb.DuckDBPyConnection, incidents_run: Run
) -> None:
    queue_totals = Table(title="Queue totals", title_justify="left", box=box.SIMPLE)
    queue_totals.add_column("Queue")
    queue_totals.add_column("Tickets", justify="right")
    queue_totals.add_column("P1", justify="right")
    queue_totals.add_column("P2", justify="right")
    for queue, count, critical, high in db.sql("""
        SELECT assigned_team, count(*) AS tickets,
               count(*) FILTER (WHERE priority = 'P1'),
               count(*) FILTER (WHERE priority = 'P2')
        FROM support_handoffs GROUP BY assigned_team ORDER BY assigned_team
    """).fetchall():
        queue_totals.add_row(
            Text(queue, style=QUEUE_COLORS.get(queue, "cyan")),
            str(count),
            Text(str(critical), style="red" if critical else "dim"),
            Text(str(high), style="yellow" if high else "dim"),
        )
    console.print(queue_totals)

    current_queue = None
    for (
        ticket,
        account,
        queue,
        score,
        priority,
        severity_score,
        metric,
        signal,
        issue,
        impact,
        evidence,
        next_step,
        incident_id,
        incident_evidence,
        agent_action,
    ) in db.execute(
        """
        SELECT h.row_id, h.account, h.assigned_team, h.routing_confidence, h.priority,
               h.severity_score, h.severity_metric, h.severity_signal, h.issue, h.impact,
               h.evidence, h.next_step, i.incident_id, i.incident_evidence, i.agent_action
        FROM support_handoffs AS h
        LEFT JOIN ticket_incident_rows() AS i ON i.ticket_id = h.row_id AND i.run_id = ?
        ORDER BY h.assigned_team, h.priority, h.row_id
        """,
        [incidents_run.run_id],
    ).fetchall():
        color = QUEUE_COLORS.get(queue, "cyan")
        if current_queue != queue:
            console.rule(Text(queue, style=f"bold {color}"), style=color, align="left")
            current_queue = queue
        details = Table.grid(padding=(0, 2))
        details.add_column(style="bold", no_wrap=True)
        details.add_column(overflow="fold")
        if score is not None:
            details.add_row("Routing score", Text(f"{score:.2f}", style=color))
        if priority:
            severity = Text(
                priority, style=f"bold {PRIORITY_COLORS.get(priority, color)}"
            )
            if severity_score is not None:
                severity.append(f" · {severity_score:.2f}/3")
            if signal:
                severity.append(f" · {metric} / {signal.replace('_', ' ')}")
            details.add_row("Severity", severity)
        for label, value in (
            ("Issue", issue),
            ("Impact", impact),
            ("Evidence", evidence),
            ("First check", next_step),
        ):
            details.add_row(label, Text(value or "—"))
        if incident_evidence:
            details.add_row("Incident match", Text(incident_id or "No incident linked"))
            details.add_row("Incident evidence", Text(incident_evidence))
            details.add_row("Incident action", Text(agent_action or "—"))
        title = f"{ticket} · {account}" if account else ticket
        console.print(
            Panel(
                details,
                title=Text(title, style="bold"),
                title_align="left",
                border_style=color,
            )
        )

    labeled_tickets = db.sql("""
        SELECT s.ticket_id, s.expected_team, h.assigned_team
        FROM support_ticket_scope AS s LEFT JOIN support_handoffs AS h ON s.ticket_id = h.row_id
        WHERE s.expected_team IS NOT NULL
    """)
    matched, labeled = labeled_tickets.aggregate(
        "count(*) FILTER (WHERE assigned_team = expected_team), count(*)"
    ).fetchall()[0]
    if labeled:
        status = "green" if matched == labeled else "yellow"
        console.print(
            Text(
                f"Fixture routing check · {matched}/{labeled} matched",
                style=f"bold {status}",
            )
        )
        if matched < labeled:
            mismatches = Table(box=box.SIMPLE, header_style="bold yellow")
            for heading in ("Ticket", "Expected queue", "Assigned queue"):
                mismatches.add_column(heading)
            for ticket, expected, assigned in (
                labeled_tickets.filter("assigned_team IS DISTINCT FROM expected_team")
                .order("ticket_id")
                .fetchall()
            ):
                mismatches.add_row(
                    Text(ticket), Text(expected), Text(assigned or "Unassigned")
                )
            console.print(mismatches)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ticket",
        action="extend",
        nargs="+",
        metavar="ID",
        help="Run only these ticket IDs. Omit to run all tickets.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB,
        help="Initialized DuckDB database (default: support.duckdb)",
    )
    parser.add_argument(
        "--show-sql",
        action="store_true",
        help="Print the executed SQL after the handoffs",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Use DuckDB AI instead of the offline SQL macros",
    )
    parser.add_argument("--model-config", type=Path, default=MODEL_CONFIG)
    parser.add_argument("--profile", help="Run live with the named model profile")
    parser.add_argument(
        "--decision-provider", help="Override the live routing provider"
    )
    parser.add_argument("--decision-model", help="Override the live routing model")
    parser.add_argument(
        "--structured-output-provider",
        "--record-provider",
        help="Override the live structured output provider",
    )
    parser.add_argument(
        "--structured-output-model",
        "--record-model",
        help="Override the live structured output model",
    )
    args = parser.parse_args()

    if not args.db.is_file():
        parser.error(
            f"Database not found: {args.db}. Run setup_demo.py with the same --db first."
        )
    with duckdb.connect(str(args.db)) as db:
        tables = {row[0] for row in db.sql("SHOW TABLES").fetchall()}
        if (
            not {
                "support_tickets",
                "support_ticket_labels",
                "severity_rubrics",
            }
            <= tables
        ):
            parser.error(
                "Database setup is incomplete. Run setup_demo.py with the same --db first."
            )
        if (
            not {
                INFERENCE_TABLE,
                "support_incidents",
                "ticket_inference",
                "ticket_incident_inference",
            }
            <= tables
            or "triage_run_id" not in db.table("ticket_incident_inference").columns
        ):
            init_database(db, tickets=None)
        try:
            prepare_ticket_input(db, args.ticket)
        except ValueError as error:
            parser.error(str(error))
        profile, description, models = configure_models(db, args)
        triage, incidents = run_dags(db, models, profile)
        console = Console()
        console.rule(
            "[bold cyan]Support triage and incident enrichment[/]", align="left"
        )
        console.print(Text(description, style="dim"))
        for run in (triage, incidents):
            counts_by_level: dict[str, int] = {}
            for name, count in run.uncached_rows.items():
                level = "severity" if name.startswith("severity_") else name
                counts_by_level[level] = counts_by_level.get(level, 0) + count
            work = "  ·  ".join(
                f"{name}: {count}" for name, count in counts_by_level.items()
            )
            console.print(Text(f"{run.dag_id} · uncached rows · {work}", style="dim"))
        print_handoffs(console, db, incidents)
        for run in (triage, incidents):
            console.print(Text(f"{run.dag_id} · run {run.run_id}", style="dim"))
        console.print(Text(f"Saved to inference · {args.db}", style="dim"))
        if args.show_sql:
            for run in (triage, incidents):
                console.rule(f"Executed SQL · {run.dag_id}", align="left")
                console.out(";\n\n".join(run.sql) + ";", highlight=False)


if __name__ == "__main__":
    main()
