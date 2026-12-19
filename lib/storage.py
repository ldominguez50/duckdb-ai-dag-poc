"""Persist model node outputs from any workflow in one DuckDB table."""

import json
from collections.abc import Callable
from functools import partial

import duckdb

from .graph import NodeResponse
from .sql import identifier, literal, qualified_identifier


class ResponseStore:
    """Store raw responses using the same connection as the workflow run."""

    def __init__(
        self, db: duckdb.DuckDBPyConnection, table: str = "node_inference_raw"
    ) -> None:
        self.db = db
        self.table = qualified_identifier(table)

    def ensure_table(self) -> None:
        self.db.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.table} (
                dag_id VARCHAR NOT NULL,
                run_id VARCHAR NOT NULL,
                row_id VARCHAR NOT NULL,
                profile VARCHAR NOT NULL,
                node VARCHAR NOT NULL,
                response VARIANT,
                node_context VARIANT,
                inferred_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (dag_id, run_id, row_id, profile, node)
            )
        """)

    def writer(self, profile: str) -> Callable[[NodeResponse], None]:
        """Build a callback for a run, labeled with its execution profile."""
        return partial(self.write, profile=profile)

    def write(self, output: NodeResponse, *, profile: str) -> None:
        """Append the node's raw response inside its stage transaction."""
        static_context = {
            key: value
            for key, value in (output.context or {}).items()
            if key not in output.context_columns
        }
        fields = [f"{literal(key)}, ?::JSON" for key in static_context]
        fields.extend(
            f"{literal(column)}, {identifier(column)}"
            for column in output.context_columns
        )
        context = (
            f"json_object({', '.join(fields)})::VARIANT" if fields else "NULL::VARIANT"
        )
        source = qualified_identifier(
            output.context_table if output.context_columns else output.table
        )
        self.db.execute(
            f"""
            INSERT INTO {self.table} BY NAME
            SELECT ? AS dag_id, ? AS run_id, row_id, ? AS profile, ? AS node,
                   response, {context} AS node_context, current_timestamp AS inferred_at
            FROM {source}
            """,
            [
                output.dag_id,
                output.run_id,
                profile,
                output.node,
                *(json.dumps(value) for value in static_context.values()),
            ],
        )
