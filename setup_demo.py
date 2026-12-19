"""Create and seed the DuckDB database used by the support-ticket demo."""

import argparse
from pathlib import Path

import duckdb

from lib import ResponseStore

ROOT = Path(__file__).resolve().parent
DEFAULT_DB = Path("support.duckdb")
TICKETS = ROOT / "data" / "support_tickets.jsonl"
RUBRICS = ROOT / "data" / "severity_rubrics.jsonl"
INCIDENTS = ROOT / "data" / "support_incidents.jsonl"
VIEWS_SQL = ROOT / "sql" / "support_views.sql"
INFERENCE_TABLE = "inference"


def ensure_inference_tables(db: duckdb.DuckDBPyConnection) -> None:
    ResponseStore(db, INFERENCE_TABLE).ensure_table()
    raw_columns = {
        column
        for (column,) in db.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'main' AND table_name = 'ticket_inference_raw'
        """).fetchall()
    }
    if raw_columns:
        source = (
            "SELECT 'support_tickets' AS dag_id, ticket_id AS row_id, * EXCLUDE (ticket_id)"
            if "ticket_id" in raw_columns
            else "SELECT *"
        )
        db.execute(f"""
            INSERT INTO inference BY NAME {source}
            FROM ticket_inference_raw ON CONFLICT DO NOTHING
        """)
        db.execute("DROP TABLE ticket_inference_raw")

    if db.execute("""
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'ticket_inference' AND table_type = 'BASE TABLE'
    """).fetchone():
        db.execute("ALTER TABLE ticket_inference RENAME TO ticket_inference_snapshot")
        if "response" in db.table("ticket_inference_snapshot").columns:
            db.execute("""
                INSERT INTO inference (dag_id, run_id, row_id, profile, node, response, inferred_at)
                SELECT 'support_tickets', 'legacy', ticket_id, profile, 'summarize', response, inferred_at
                FROM ticket_inference_snapshot WHERE response IS NOT NULL
                QUALIFY row_number() OVER (PARTITION BY ticket_id, profile ORDER BY inferred_at DESC) = 1
                ON CONFLICT DO NOTHING
            """)
    db.execute(VIEWS_SQL.read_text(encoding="utf-8"))


def init_database(
    db: duckdb.DuckDBPyConnection, tickets: Path | None = TICKETS
) -> None:
    db.execute("BEGIN TRANSACTION")
    try:
        if db.sql("""
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'main' AND table_name = 'support_tickets' AND column_name = 'ticket'
        """).fetchall():
            db.execute("ALTER TABLE support_tickets RENAME TO support_ticket_raw")
        db.execute("""
            CREATE TABLE IF NOT EXISTS support_ticket_raw (
                ticket_id VARCHAR PRIMARY KEY,
                ticket VARIANT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS support_tickets (
                ticket_id VARCHAR PRIMARY KEY,
                account VARCHAR,
                subject VARCHAR,
                message VARCHAR,
                business_impact VARCHAR,
                latest_update VARCHAR
            );
            CREATE TABLE IF NOT EXISTS support_ticket_labels (
                ticket_id VARCHAR PRIMARY KEY,
                expected_team VARCHAR NOT NULL
            );
            CREATE TABLE IF NOT EXISTS support_incidents (
                incident_id VARCHAR PRIMARY KEY,
                team VARCHAR NOT NULL,
                opened_at TIMESTAMPTZ NOT NULL,
                status VARCHAR NOT NULL,
                component VARCHAR NOT NULL,
                symptom VARCHAR NOT NULL,
                error_code VARCHAR NOT NULL,
                verified_update VARCHAR NOT NULL
            );
            CREATE TABLE IF NOT EXISTS severity_rubrics (
                rubric_id VARCHAR NOT NULL,
                level UTINYINT NOT NULL,
                priority VARCHAR NOT NULL,
                description VARCHAR NOT NULL,
                PRIMARY KEY (rubric_id, level)
            );
        """)
        ensure_inference_tables(db)
        if tickets is not None:
            import_tickets(db, tickets)
        db.execute("""
            INSERT INTO support_tickets
            SELECT ticket_id,
                   variant_extract_string(ticket, 'account'),
                   variant_extract_string(ticket, 'subject'),
                   variant_extract_string(ticket, 'message'),
                   variant_extract_string(ticket, 'business_impact'),
                   variant_extract_string(ticket, 'latest_update')
            FROM support_ticket_raw ON CONFLICT DO NOTHING
        """)
        if not db.sql("SELECT 1 FROM severity_rubrics LIMIT 1").fetchall():
            db.execute(
                """
                INSERT INTO severity_rubrics BY NAME
                SELECT * FROM read_json(?, format = 'newline_delimited')
                """,
                [str(RUBRICS)],
            )
        db.execute(
            """
            INSERT INTO support_incidents BY NAME
            SELECT * FROM read_json(?, format = 'newline_delimited', columns = {
                incident_id: 'VARCHAR', team: 'VARCHAR', opened_at: 'TIMESTAMPTZ',
                status: 'VARCHAR', component: 'VARCHAR', symptom: 'VARCHAR',
                error_code: 'VARCHAR', verified_update: 'VARCHAR'
            }) ON CONFLICT DO NOTHING
            """,
            [str(INCIDENTS)],
        )
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise


def import_tickets(db: duckdb.DuckDBPyConnection, tickets: Path) -> None:
    db.execute(
        """
        CREATE OR REPLACE TEMP TABLE imported_support_tickets AS
        SELECT json->>'ticket_id' AS ticket_id,
               json->>'expected_team' AS expected_team,
               json_merge_patch(json, '{"ticket_id": null, "expected_team": null}')::VARIANT AS ticket
        FROM read_json_objects(?, format = 'newline_delimited')
        """,
        [str(tickets)],
    )
    db.execute("""
        INSERT INTO support_ticket_raw
        SELECT ticket_id, ticket FROM imported_support_tickets ON CONFLICT DO NOTHING;
        INSERT INTO support_ticket_labels
        SELECT ticket_id, expected_team FROM imported_support_tickets
        WHERE expected_team IS NOT NULL ON CONFLICT DO NOTHING;
        DROP TABLE imported_support_tickets;
    """)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--db", type=Path, default=DEFAULT_DB, help="DuckDB database file"
    )
    parser.add_argument(
        "--tickets", type=Path, default=TICKETS, help="Ticket JSONL seed file"
    )
    args = parser.parse_args()
    if not args.tickets.is_file():
        parser.error(f"Ticket file not found: {args.tickets}")
    with duckdb.connect(str(args.db)) as db:
        init_database(db, args.tickets)
        count = db.sql("SELECT count(*) FROM support_tickets").fetchall()[0][0]
    print(f"Database ready · {args.db} · {count} tickets")


if __name__ == "__main__":
    main()
