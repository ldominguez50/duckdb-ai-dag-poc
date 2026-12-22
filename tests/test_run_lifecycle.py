import tempfile
import unittest
from pathlib import Path

import duckdb

from lib import Edge, Graph, Node, Workflow


def temporary_objects(db):
    return set(
        db.execute("""
        SELECT table_name FROM duckdb_tables() WHERE temporary
        UNION SELECT view_name FROM duckdb_views() WHERE temporary AND NOT internal
    """).fetchall()
    )


class RunLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        self.graph = Graph(
            [Node("a", "SELECT * FROM $input", cache_version="1")], [], entry="a"
        )

    def test_schema_and_scope_isolate_cache(self):
        db = self.db
        self.graph.run(db, "SELECT 1 row_id, 2 x")
        source = "SELECT 1 row_id, '002' x"
        run = self.graph.run(db, source)
        self.assertEqual(
            db.execute(f"SELECT x, typeof(x) FROM {run.tables['a']}").fetchone(),
            ("002", "VARCHAR"),
        )
        for options, expected in [
            ({}, 0),
            ({"dag_id": "other"}, 1),
            ({"cache_namespace": "other"}, 1),
        ]:
            self.assertEqual(
                self.graph.run(db, source, **options).uncached_rows["a"], expected
            )

    def test_bound_output_type_changes(self):
        graph = Graph(
            [Node("a", "SELECT *, f() AS x FROM $input", cache_version="1")],
            [],
            entry="a",
        )
        for expression, expected in [("2", 2), ("'002'", "002")]:
            self.db.execute(f"CREATE OR REPLACE TEMP MACRO f() AS {expression}")
            run = graph.run(self.db, "SELECT 1 row_id")
            self.assertEqual(
                self.db.execute(f"SELECT x FROM {run.tables['a']}").fetchone()[0],
                expected,
            )

    def test_cleanup_and_callback_failure(self):
        db = self.db
        db.execute("CREATE TEMP TABLE run_caller AS SELECT 1 row_id")
        graph = Graph(
            [
                Node("a", "SELECT * FROM $input"),
                Node(
                    "b",
                    "SELECT *, 1 AS response FROM $input",
                    cache_version="1",
                    model_output=True,
                ),
            ],
            [Edge("a", "b")],
            entry="a",
        )
        source = "SELECT * FROM run_caller"
        baseline = temporary_objects(db)

        def fail(output):
            raise RuntimeError("writer failed")

        with self.assertRaisesRegex(RuntimeError, "writer failed"):
            graph.run(db, source, on_response=fail)
        self.assertEqual(temporary_objects(db), baseline)
        with graph.run(db, source) as first:
            retained = temporary_objects(db)
            self.assertEqual(len(retained - baseline), 4)
            for _ in range(100):
                with graph.run(db, source) as other:
                    self.assertEqual(other.uncached_rows["b"], 0)
            other.close()
            self.assertEqual(temporary_objects(db), retained)
            self.assertEqual(
                db.execute(f"SELECT * FROM {first.tables['b']}").fetchall(), [(1, 1)]
            )
        self.assertEqual(temporary_objects(db), baseline)

    def test_read_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "source.duckdb")
            with duckdb.connect(path) as db:
                db.execute("CREATE TABLE src AS SELECT 1 row_id")
            with duckdb.connect(path, read_only=True) as db:
                workflow = Workflow("test", self.graph, "SELECT * FROM src", ("a",))
                with workflow.run(db, cache=False) as run:
                    self.assertEqual(run.uncached_rows, {"a": 1})
                Graph([Node("a", "SELECT * FROM $input")], [], entry="a").run(
                    db, workflow.source_sql
                )
                self.assertFalse(
                    db.execute(
                        "SELECT 1 FROM duckdb_schemas() WHERE schema_name='dag'"
                    ).fetchall()
                )
