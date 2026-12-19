"""Compile YAML declarations and stored scoring rubrics into a DuckDB graph."""

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import duckdb
import yaml

from .graph import Edge, Graph, Node, NodeResponse, Run
from .models import ModelBackend
from .sql import identifier, literal, qualified_identifier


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
    ) -> Run:
        return self.graph.run(
            db, self.source_sql, dag_id=self.dag_id, on_response=on_response
        )


def resolve_scores(
    db: duckdb.DuckDBPyConnection | None, references: Mapping, node_name: str
) -> dict[str, list[str]]:
    if not references:
        return {}
    if db is None:
        raise ValueError(
            f"Decision node {node_name!r} requires a connection to read its rubrics"
        )
    scores = {}
    for field, reference in references.items():
        table = qualified_identifier(reference["table"])
        rubric = reference["rubric"]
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
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    if spec["version"] != 1:
        raise ValueError("Only workflow version 1 is supported")
    nodes = []
    for name, node in spec["nodes"].items():
        declared_kind = node["kind"]
        # Keep existing YAML and the ModelBackend kind values compatible.
        kind = {
            "expression": "model",
            "structured_output": "record",
        }.get(declared_kind, declared_kind)
        routing = node.get("routing", "first_match")
        if kind == "sql":
            nodes.append(Node(name, node["query"].strip(), routing=routing))
            continue
        if kind not in {"decision", "record", "model"}:
            raise ValueError(f"Unknown node kind {declared_kind!r} for {name}")
        scores = resolve_scores(db, node.get("scores", {}), name)
        if scores.keys() & node.get("choices", {}).keys():
            raise ValueError(
                f"Node {name!r} uses the same field as a choice and a score"
            )
        if kind == "model":
            expression = node["expression"]
            encoding = node.get("format", "value")
            if encoding not in {"json", "value"}:
                raise ValueError(
                    f"Unknown response format {encoding!r} for node {name!r}"
                )
            provider_json = encoding == "json"
        else:
            if models is None:
                raise ValueError(f"Node {name!r} requires a model backend")
            expression = models.expression({**node, "kind": kind, "scores": scores})
            provider_json = models.returns_provider_json(kind)
        expression = expression.replace("$", "$$")
        source = "$input"
        if context := node.get("context"):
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
            node.get("revision", 1),
        ]
        if scores:
            version.append(scores)
        revision = json.dumps(version)
        prepare = None
        if derived := node.get("derive"):
            columns = ", ".join(
                f"({expression}) AS {identifier(key)}"
                for key, expression in derived.items()
            ).replace("$", "$$")
            prepare = f"SELECT *, {columns} FROM $input"
        context_columns = node.get("response_context", [])
        if not isinstance(context_columns, list) or not all(
            isinstance(column, str) for column in context_columns
        ):
            raise ValueError(
                f"Node {name!r} response_context must be a list of column names"
            )
        nodes.append(
            Node(
                name,
                query,
                routing=routing,
                cache_version=revision,
                prepare_sql=prepare,
                model_output=True,
                context=node.get("context"),
                context_columns=tuple(context_columns),
            )
        )

    edges = []
    for edge in spec["edges"]:
        if ("when" in edge) == (edge.get("otherwise") is True):
            raise ValueError(
                "Each edge requires either a SQL predicate or otherwise: true"
            )
        edges.append(Edge(edge["from"], edge["to"], edge.get("when")))
    graph = Graph(nodes, edges, entry=spec["entry"])
    outputs = tuple(spec["outputs"])
    if not outputs or set(outputs) - graph.nodes.keys():
        raise ValueError("Workflow outputs must name existing nodes")
    source = spec["source"].strip()
    if re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*){0,2}", source, flags=re.ASCII):
        table = qualified_identifier(source)
        source = f"SELECT * FROM {table}"
    dag_id = spec.get("dag_id", path.stem)
    if not isinstance(dag_id, str) or not dag_id.strip():
        raise ValueError("Workflow dag_id must be a nonempty string")
    return Workflow(dag_id, graph, source, outputs)
