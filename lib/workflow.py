"""Compile YAML declarations and stored scoring rubrics into a DuckDB graph."""

import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb
import yaml
from pydantic import ValidationError

from .graph import Edge, Graph, Node, NodeResponse, Run
from .models import DuckDBAI, ModelBackend, SqlMacros
from .sql import identifier, literal, qualified_identifier
from .workflow_spec import ExpressionSpec, ScoreSpec, SqlSpec, WorkflowSpec


@dataclass(frozen=True)
class Workflow:
    dag_id: str
    graph: Graph
    source_sql: str
    outputs: tuple[str, ...]

    def run(
        self,
        db: duckdb.DuckDBPyConnection,
        *,
        on_response: Callable[[NodeResponse], None] | None = None,
        cache: bool = True,
        cache_namespace: str = "default",
    ) -> Run:
        return self.graph.run(
            db,
            self.source_sql,
            dag_id=self.dag_id,
            on_response=on_response,
            cache=cache,
            cache_namespace=cache_namespace,
        )


def resolve_scores(
    db: duckdb.DuckDBPyConnection | None,
    references: dict[str, ScoreSpec],
    node_name: str,
) -> dict[str, list[str]]:
    if not references:
        return {}
    if db is None:
        raise ValueError(
            f"Decision node {node_name!r} requires a connection to read its rubrics"
        )
    scores = {}
    for field, reference in references.items():
        table = qualified_identifier(reference.table)
        rubric = reference.rubric
        rows = db.execute(
            f"SELECT level, description FROM {table} WHERE rubric_id = ? ORDER BY level",
            [rubric],
        ).fetchall()
        if not 2 <= len(rows) <= 10 or [level for level, _ in rows] != list(
            range(len(rows))
        ):
            raise ValueError(
                f"Rubric {rubric!r} must have 2–10 consecutive levels starting at 0"
            )
        scores[field] = [description for _, description in rows]
    return scores


def load_workflow(
    path: Path,
    models: ModelBackend | None = None,
    *,
    db: duckdb.DuckDBPyConnection | None = None,
) -> Workflow:
    backend = None
    if isinstance(models, SqlMacros):
        backend = "offline"
    elif isinstance(models, DuckDBAI):
        backend = "live"
    try:
        spec = WorkflowSpec.model_validate(
            yaml.safe_load(path.read_text(encoding="utf-8")),
            context={"backend": backend},
            extra="forbid" if backend or models is None else None,
        )
    except ValidationError as error:
        error.add_note(f"Workflow file: {path}")
        raise

    nodes = []
    for name, node in spec.nodes.items():
        if isinstance(node, SqlSpec):
            nodes.append(Node(name, node.query.strip(), routing=node.routing))
            continue
        scores = resolve_scores(db, node.scores, name)
        if isinstance(node, ExpressionSpec):
            expression = node.expression
            provider_json = node.format == "json"
        else:
            if models is None:
                raise ValueError(f"Node {name!r} requires a model backend")
            # Keep the ModelBackend kind values compatible with custom backends.
            kind = "record" if node.kind == "structured_output" else node.kind
            settings = node.model_dump(by_alias=True, exclude_unset=True)
            expression = models.expression({**settings, "kind": kind, "scores": scores})
            provider_json = models.returns_provider_json(kind)
        expression = expression.replace("$", "$$")
        source = "$input"
        if context := node.context:
            constants = ", ".join(
                f"{literal(value)} AS {identifier(key)}"
                for key, value in context.items()
            ).replace("$", "$$")
            source = f"(SELECT *, {constants} FROM $input)"
        response = (
            "model_result::JSON::VARIANT" if provider_json else "model_result::VARIANT"
        )
        query = f"""
            WITH called AS MATERIALIZED (
                SELECT *, {expression} AS model_result FROM {source}
            )
            SELECT COLUMNS(lambda column_name: column_name NOT IN ('model_result', 'response')),
                   {response} AS response
            FROM called
        """
        # Offline macro changes and live schema/prompt/model changes invalidate their cache.
        version = [
            models.revision if models else "sql-expression-v1",
            node.revision,
        ]
        if scores:
            version.append(scores)
        revision = json.dumps(version)
        prepare = None
        if derived := node.derive:
            columns = ", ".join(
                f"({expression}) AS {identifier(key)}"
                for key, expression in derived.items()
            ).replace("$", "$$")
            prepare = f"SELECT *, {columns} FROM $input"
        nodes.append(
            Node(
                name,
                query,
                routing=node.routing,
                cache_version=revision,
                prepare_sql=prepare,
                model_output=True,
                context=node.context,
                context_columns=tuple(node.response_context),
            )
        )

    edges = [Edge(edge.source, edge.to, edge.when) for edge in spec.edges]
    graph = Graph(nodes, edges, entry=spec.entry)
    source = spec.source.strip()
    if re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*){0,2}", source, flags=re.ASCII):
        table = qualified_identifier(source)
        source = f"SELECT * FROM {table}"
    return Workflow(spec.dag_id or path.stem, graph, source, tuple(spec.outputs))
