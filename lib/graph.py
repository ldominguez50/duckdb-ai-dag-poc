"""A small executor for row-oriented SQL graphs in DuckDB."""

from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from graphlib import TopologicalSorter
from hashlib import sha256
from string import Template
from uuid import uuid4

import duckdb


@dataclass(frozen=True)
class Node:
    name: str
    sql: str
    routing: str = "first_match"
    cache_version: str | None = None
    prepare_sql: str | None = None
    model_output: bool = False
    context: Mapping[str, str] | None = None
    context_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class Edge:
    source: str
    target: str
    when: str | None = None


@dataclass(frozen=True)
class NodeResponse:
    dag_id: str
    run_id: str
    node: str
    table: str
    context_table: str
    context: Mapping[str, str] | None
    context_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class Run:
    dag_id: str
    run_id: str
    # Run relations are available for the lifetime of the connection.
    tables: dict[str, str]
    context_tables: dict[str, str]
    routes: dict[str, str]
    uncached_rows: dict[str, int]
    sql: tuple[str, ...]


class Graph:
    def __init__(self, nodes: list[Node], edges: list[Edge], *, entry: str):
        self.nodes = {node.name: node for node in nodes}
        self.incoming: dict[str, list[Edge]] = defaultdict(list)
        self.outgoing: dict[str, list[Edge]] = defaultdict(list)
        if len(self.nodes) != len(nodes) or entry not in self.nodes:
            raise ValueError("Node names must be unique and the entry node must exist")
        for edge in edges:
            if edge.source not in self.nodes or edge.target not in self.nodes:
                raise ValueError(f"Unknown endpoint in {edge}")
            self.incoming[edge.target].append(edge)
            self.outgoing[edge.source].append(edge)
        roots = set(self.nodes) - set(self.incoming)
        for node in nodes:
            outgoing = self.outgoing[node.name]
            if node.routing not in {"first_match", "fan_out"}:
                raise ValueError(f"Invalid routing for {node.name}: {node.routing}")
            targets = {edge.target for edge in outgoing}
            if len(targets) != len(outgoing):
                raise ValueError(f"Duplicate edges from {node.name} to the same target")
            for index, edge in enumerate(outgoing):
                if edge.when is None and index != len(outgoing) - 1:
                    raise ValueError(f"The default edge from {node.name} must be last")
        if roots != {entry}:
            raise ValueError("The entry node must be the only root")
        self.order = tuple(
            TopologicalSorter(
                {
                    name: {edge.source for edge in self.incoming.get(name, [])}
                    for name in self.nodes
                }
            ).static_order()
        )
        self.entry = entry

    def run(
        self,
        db: duckdb.DuckDBPyConnection,
        source_sql: str,
        *,
        dag_id: str = "ad_hoc",
        on_response: Callable[[NodeResponse], None] | None = None,
    ) -> Run:
        run_id = uuid4().hex[:12]
        statements: list[str] = []
        tables: dict[str, str] = {}
        context_tables: dict[str, str] = {}
        routes: dict[str, str] = {}
        edge_tables: dict[Edge, str] = {}
        uncached: dict[str, int] = {}

        def execute(sql: str) -> duckdb.DuckDBPyConnection:
            statements.append(sql.strip())
            return db.execute(sql)

        execute("CREATE SCHEMA IF NOT EXISTS dag")
        for index, name in enumerate(self.order):
            node = self.nodes[name]
            stage = f"temp.main.run_{run_id}_{index}"
            inputs = f"{stage}_inputs"
            if name == self.entry:
                input_query = source_sql
            else:
                # Fan-in stacks compatible tables. Duplicate IDs require explicit resolution.
                input_query = " UNION ALL BY NAME ".join(
                    f"SELECT * FROM {edge_tables[edge]}" for edge in self.incoming[name]
                )
            if node.prepare_sql is not None:
                input_query = Template(node.prepare_sql).substitute(
                    input=f"({input_query}) AS input_rows"
                )
            execute(f"CREATE TEMP TABLE {inputs} AS {input_query}")
            invalid_ids = execute(f"""
                SELECT row_id FROM {inputs}
                GROUP BY row_id HAVING row_id IS NULL OR count(*) > 1 LIMIT 1
            """).fetchone()
            if invalid_ids is not None:
                raise ValueError(f"{name} requires one non-null row_id per input row")

            execute("BEGIN TRANSACTION")
            try:
                if node.cache_version is None:
                    query = Template(node.sql).substitute(input=inputs)
                    execute(f"CREATE TEMP TABLE {stage} AS {query}")
                else:
                    uncached[name] = self._run_cached(execute, node, stage, inputs)
                if node.model_output:
                    output = f"{stage}_output"
                    execute(
                        f"CREATE TEMP VIEW {output} AS SELECT row_id, response FROM {stage}"
                    )
                    if on_response is not None:
                        on_response(
                            NodeResponse(
                                dag_id,
                                run_id,
                                name,
                                output,
                                stage,
                                node.context,
                                node.context_columns,
                            )
                        )
                else:
                    output = stage
                execute("COMMIT")
            except Exception:
                execute("ROLLBACK")
                raise
            tables[name] = output
            context_tables[name] = stage

            if self.outgoing[name]:
                route_table = f"{stage}_routes"
                routes[name] = route_table
                edge_tables.update(self._route(execute, node, stage, route_table))
        return Run(
            dag_id, run_id, tables, context_tables, routes, uncached, tuple(statements)
        )

    def _run_cached(self, execute, node: Node, stage: str, inputs: str) -> int:
        # The version covers model settings or macros defined outside the SQL string.
        digest = sha256(
            repr((node.name, node.cache_version, node.sql)).encode()
        ).hexdigest()
        cache = f"dag.cache_{digest[:24]}"
        keyed = f"{inputs}_keyed"
        pending = f"{inputs}_pending"
        prepared = Template(node.sql)
        execute(f"""
            CREATE TEMP TABLE {keyed} AS
            SELECT src.*, sha256(to_json(src)) AS __dag_key FROM {inputs} AS src
        """)
        empty_query = prepared.substitute(input=keyed)
        execute(
            f"CREATE TABLE IF NOT EXISTS {cache} AS SELECT * FROM ({empty_query}) LIMIT 0"
        )
        execute(f"""
            CREATE TEMP TABLE {pending} AS
            SELECT k.* FROM {keyed} AS k
            ANTI JOIN {cache} AS c USING (__dag_key)
        """)
        pending_count = execute(f"SELECT count(*) FROM {pending}").fetchone()[0]
        if pending_count:
            result = f"{inputs}_result"
            query = prepared.substitute(input=pending)
            execute(f"CREATE TEMP TABLE {result} AS {query}")
            mismatch = execute(f"""
                (SELECT row_id, __dag_key FROM {pending}
                 EXCEPT ALL SELECT row_id, __dag_key FROM {result})
                UNION ALL
                (SELECT row_id, __dag_key FROM {result}
                 EXCEPT ALL SELECT row_id, __dag_key FROM {pending})
                LIMIT 1
            """).fetchone()
            if mismatch is not None:
                raise ValueError(
                    f"{node.name} must return one result per input, preserving its keys"
                )
            execute(f"INSERT INTO {cache} BY NAME SELECT * FROM {result}")
        execute(f"""
            CREATE TEMP TABLE {stage} AS
            SELECT c.* EXCLUDE (__dag_key)
            FROM {keyed} AS k JOIN {cache} AS c USING (__dag_key)
        """)
        return pending_count

    def _route(
        self, execute, node: Node, stage: str, route_table: str
    ) -> dict[Edge, str]:
        edges = self.outgoing[node.name]
        cases = [
            (index, edge.when)
            for index, edge in enumerate(edges)
            if edge.when is not None
        ]
        default = len(edges) - 1 if edges[-1].when is None else None
        if node.routing == "first_match":
            fallback = str(default) if default is not None else "NULL"
            clauses = " ".join(
                f"WHEN ({condition}) IS TRUE THEN {index}" for index, condition in cases
            )
            choice = f"CASE {clauses} ELSE {fallback} END" if cases else fallback
            query = f"SELECT row_id, {choice} AS edge_index FROM {stage}"
        else:
            selections = [
                f"SELECT row_id, {index} AS edge_index FROM {stage} WHERE ({condition}) IS TRUE"
                for index, condition in cases
            ]
            if default is not None:
                matched = " OR ".join(
                    f"(({condition}) IS TRUE)" for _, condition in cases
                )
                selections.append(
                    f"SELECT row_id, {default} AS edge_index FROM {stage} WHERE NOT ({matched or 'FALSE'})"
                )
            query = " UNION ALL ".join(selections)
        execute(f"CREATE TEMP TABLE {route_table} AS {query}")
        outputs = {}
        for index, edge in enumerate(edges):
            table = f"{stage}_edge_{index}"
            execute(f"""
                CREATE TEMP TABLE {table} AS
                SELECT s.* FROM {stage} AS s JOIN {route_table} AS r USING (row_id)
                WHERE r.edge_index = {index}
            """)
            outputs[edge] = table
        return outputs
