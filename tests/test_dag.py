import json
import tempfile
import unittest
from graphlib import CycleError
from pathlib import Path

import duckdb

from demo import (
    DEFAULT_DAG,
    MACROS,
    MODEL_CONFIG,
    prepare_handoffs,
    prepare_ticket_input,
    run_dags,
)
from lib import (
    Edge,
    Endpoint,
    Graph,
    Node,
    ResponseStore,
    SqlMacros,
    load_model_profile,
    load_workflow,
)
from setup_demo import INFERENCE_TABLE, TICKETS, ensure_inference_tables, init_database


class DecisionDagTests(unittest.TestCase):
    def test_ticket_columns_and_raw_payload_persist(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            source = path / "tickets.jsonl"
            source.write_text(
                json.dumps(
                    {
                        "ticket_id": "example-1",
                        "subject": "Webhook failure",
                        "expected_team": "Integrations",
                        "channel_details": {"channel": "email", "attempts": [1, 2]},
                    }
                )
                + "\n"
            )
            database = str(path / "tickets.duckdb")
            with duckdb.connect(database) as db:
                init_database(db, source)
                prepare_ticket_input(db, None)
                workflow = load_workflow(DEFAULT_DAG, SqlMacros("test-v1"), db=db)
                self.assertEqual(
                    workflow.source_sql, 'SELECT * FROM "support_ticket_input"'
                )
                unpacked = db.sql(workflow.source_sql)
                self.assertEqual(
                    unpacked.columns,
                    [
                        "row_id",
                        "account",
                        "subject",
                        "message",
                        "business_impact",
                        "latest_update",
                    ],
                )
                self.assertEqual(
                    unpacked.fetchall(),
                    [("example-1", None, "Webhook failure", None, None, None)],
                )
            with duckdb.connect(database) as db:
                payload_type, payload = db.sql("""
                    SELECT typeof(ticket), to_json(ticket) FROM support_ticket_raw
                    WHERE ticket_id = 'example-1'
                """).fetchall()[0]
                self.assertEqual(payload_type, "VARIANT")
                self.assertEqual(
                    json.loads(payload),
                    {
                        "subject": "Webhook failure",
                        "channel_details": {"channel": "email", "attempts": [1, 2]},
                    },
                )

    def test_migrates_legacy_variant_table_without_replacing_ticket_data(self):
        with duckdb.connect() as db:
            db.execute("""
                CREATE TABLE support_tickets (ticket_id VARCHAR PRIMARY KEY, ticket VARIANT NOT NULL);
                INSERT INTO support_tickets VALUES
                    ('legacy-1', '{"subject": "Existing ticket", "details": [2, 1]}'::JSON::VARIANT);
            """)
            init_database(db, tickets=None)
            self.assertEqual(
                db.sql("SELECT ticket_id, subject FROM support_tickets").fetchall(),
                [("legacy-1", "Existing ticket")],
            )
            self.assertEqual(
                db.sql(
                    "SELECT to_json(variant_extract(ticket, 'details')) FROM support_ticket_raw"
                ).fetchall(),
                [("[2,1]",)],
            )
            db.execute(
                "UPDATE support_tickets SET subject = 'Edited subject' WHERE ticket_id = 'legacy-1'"
            )
            init_database(db, tickets=None)
            prepare_ticket_input(db, None)
            self.assertEqual(
                db.sql("SELECT subject FROM support_ticket_input").fetchall(),
                [("Edited subject",)],
            )

    def test_setup_and_inference_persist_across_connections(self):
        with tempfile.TemporaryDirectory() as directory:
            seed = Path(directory) / "tickets.jsonl"
            seed.write_bytes(TICKETS.read_bytes())
            database = str(Path(directory) / "test.duckdb")
            with duckdb.connect(database) as db:
                init_database(db, seed)
                self.assertEqual(
                    db.sql("SELECT count(*) FROM ticket_inference").fetchall(), [(0,)]
                )
            seed.unlink()

            with duckdb.connect(database) as db:
                db.execute(MACROS.read_text())
                models = SqlMacros("test-v1")
                prepare_ticket_input(db, ["SUP-4103", "SUP-4104"])
                first, first_incidents = run_dags(db, models, "offline")
                self.assertEqual(
                    db.table(first.tables["summarize"]).columns, ["row_id", "response"]
                )
                self.assertEqual(
                    db.table(first.routes["classify"]).count("*").fetchall(), [(2,)]
                )

            with duckdb.connect(database) as db:
                self.assertEqual(
                    db.execute("""
                    SELECT table_name FROM information_schema.tables
                    WHERE starts_with(table_name, 'run_')
                    """).fetchall(),
                    [],
                )
                db.execute(MACROS.read_text())
                prepare_ticket_input(db, ["SUP-4103"])
                latest, latest_incidents = run_dags(db, models, "another-profile")
                self.assertTrue(
                    all(count == 0 for count in latest.uncached_rows.values())
                )
                self.assertTrue(
                    all(count == 0 for count in latest_incidents.uncached_rows.values())
                )

            with duckdb.connect(database, read_only=True) as db:
                self.assertEqual(
                    db.sql("""
                    SELECT ticket_id, profile, priority FROM ticket_inference ORDER BY ticket_id
                """).fetchall(),
                    [
                        ("SUP-4103", "another-profile", "P2"),
                        ("SUP-4104", "offline", "P1"),
                    ],
                )
                self.assertNotIn("response", db.table("ticket_inference").columns)
                self.assertNotIn("results", db.table("ticket_inference").columns)
                responses = db.execute(
                    """
                    SELECT row_id, node, typeof(response), to_json(response)
                    FROM inference WHERE dag_id = ? AND run_id = ? ORDER BY row_id, node
                """,
                    [first.dag_id, first.run_id],
                ).fetchall()
                self.assertEqual(
                    [(ticket, node, dtype) for ticket, node, dtype, _ in responses],
                    [
                        ("SUP-4103", "classify", "VARIANT"),
                        ("SUP-4103", "severity_integrations", "VARIANT"),
                        ("SUP-4103", "summarize", "VARIANT"),
                        ("SUP-4104", "classify", "VARIANT"),
                        ("SUP-4104", "severity_reliability", "VARIANT"),
                        ("SUP-4104", "summarize", "VARIANT"),
                    ],
                )
                self.assertIn("WH-7813", json.loads(responses[2][3])["evidence"])
                self.assertEqual(
                    db.sql(
                        "SELECT dag_id, count(*) FROM inference GROUP BY dag_id ORDER BY dag_id"
                    ).fetchall(),
                    [("support_incidents", 6), ("support_tickets", 9)],
                )
                self.assertEqual(
                    db.execute(
                        """
                    SELECT row_id, node FROM inference WHERE run_id = ? ORDER BY row_id, node
                    """,
                        [first_incidents.run_id],
                    ).fetchall(),
                    [
                        ("SUP-4103", "assess_incident"),
                        ("SUP-4103", "write_incident_note"),
                        ("SUP-4104", "assess_incident"),
                        ("SUP-4104", "write_incident_note"),
                    ],
                )
                self.assertEqual(
                    db.sql("""
                    SELECT ticket_id, run_id, relationship, incident_id
                    FROM ticket_incident_inference ORDER BY ticket_id
                    """).fetchall(),
                    [
                        (
                            "SUP-4103",
                            latest_incidents.run_id,
                            "different_symptom",
                            None,
                        ),
                        (
                            "SUP-4104",
                            first_incidents.run_id,
                            "likely_related",
                            "INC-2601",
                        ),
                    ],
                )
                self.assertEqual(
                    db.execute(
                        """
                    SELECT ticket_id, priority FROM ticket_handoff_rows()
                    WHERE run_id = ? ORDER BY ticket_id
                    """,
                        [first.run_id],
                    ).fetchall(),
                    [("SUP-4103", "P2"), ("SUP-4104", "P1")],
                )

    def test_migrates_ticket_specific_raw_history_to_dag_and_row_ids(self):
        with duckdb.connect() as db:
            init_database(db, tickets=None)
            db.execute("""
                CREATE TABLE ticket_inference_raw (
                    run_id VARCHAR, ticket_id VARCHAR, profile VARCHAR, node VARCHAR,
                    response VARIANT, node_context VARIANT, inferred_at TIMESTAMPTZ,
                    PRIMARY KEY (run_id, ticket_id, profile, node)
                );
                INSERT INTO ticket_inference_raw VALUES (
                    'old-run', 'SUP-4103', 'offline', 'severity_integrations',
                    '{"severity_score":2}'::JSON::VARIANT, '{"team":"Integrations"}'::JSON::VARIANT,
                    TIMESTAMPTZ '2026-12-18 12:00:00+00'
                );
            """)
            ensure_inference_tables(db)
            ensure_inference_tables(db)
            self.assertEqual(
                db.sql("""
                SELECT dag_id, run_id, row_id, to_json(response), to_json(node_context),
                       inferred_at = TIMESTAMPTZ '2026-12-18 12:00:00+00'
                FROM inference
            """).fetchall(),
                [
                    (
                        "support_tickets",
                        "old-run",
                        "SUP-4103",
                        '{"severity_score":2}',
                        '{"team":"Integrations"}',
                        True,
                    )
                ],
            )

    def test_migrates_legacy_inference_and_preserves_raw_history(self):
        with duckdb.connect() as db:
            init_database(db, tickets=None)
            db.execute("""
                DROP VIEW ticket_inference;
                CREATE TABLE ticket_inference AS
                SELECT * EXCLUDE (run_id), NULL::VARIANT AS response FROM ticket_handoff_rows();
                INSERT INTO ticket_inference
                    (ticket_id, profile, assigned_team, priority, response, inferred_at)
                VALUES
                    ('old-1', 'offline', 'Billing', 'P3', '{"issue":"earlier"}'::JSON::VARIANT,
                     TIMESTAMPTZ '2026-01-01 00:00:00+00'),
                    ('old-1', 'openai', 'Integrations', 'P2', '{"usage":{"tokens":999}}'::JSON::VARIANT,
                     TIMESTAMPTZ '2026-01-02 00:00:00+00');
            """)
            ensure_inference_tables(db)
            self.assertEqual(
                db.sql(
                    "SELECT ticket_id, profile, priority FROM ticket_inference_snapshot ORDER BY profile"
                ).fetchall(),
                [("old-1", "offline", "P3"), ("old-1", "openai", "P2")],
            )
            self.assertEqual(
                db.sql("SELECT count(*) FROM ticket_inference_snapshot").fetchall(),
                [(2,)],
            )
            self.assertEqual(
                db.sql("SELECT count(*) FROM inference").fetchall(), [(2,)]
            )
            raw = db.sql(
                "SELECT to_json(response) FROM inference WHERE profile = 'openai'"
            ).fetchall()[0][0]
            self.assertEqual(json.loads(raw), {"usage": {"tokens": 999}})

    def test_loads_only_selected_ticket_ids(self):
        with duckdb.connect() as db:
            init_database(db)
            prepare_ticket_input(db, ["SUP-4103", "SUP-4108"])
            self.assertEqual(
                db.sql(
                    "SELECT row_id FROM support_ticket_input ORDER BY row_id"
                ).fetchall(),
                [("SUP-4103",), ("SUP-4108",)],
            )
            with self.assertRaisesRegex(ValueError, "SUP-9999"):
                prepare_ticket_input(db, ["SUP-4103", "SUP-9999"])

    def test_ticket_workflow_routes_and_summarizes_every_fixture(self):
        with duckdb.connect() as db:
            init_database(db)
            prepare_ticket_input(db, None)
            db.execute(MACROS.read_text())
            workflow = load_workflow(DEFAULT_DAG, SqlMacros("test-v1"), db=db)
            run = self.run_with_raw(db, workflow, "offline")
            prepare_handoffs(db, run)
            table = "support_handoffs"
            self.assertEqual(
                run.uncached_rows,
                {
                    "classify": 14,
                    "severity_billing": 3,
                    "severity_identity": 3,
                    "severity_integrations": 3,
                    "severity_reliability": 3,
                    "severity_triage": 2,
                    "summarize": 14,
                },
            )
            self.assertEqual(
                db.execute(f"""
                SELECT count(*) FROM support_ticket_scope AS s LEFT JOIN {table} AS h ON s.ticket_id = h.row_id
                WHERE expected_team IS DISTINCT FROM assigned_team
            """).fetchone()[0],
                0,
            )
            self.assertEqual(
                db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 14
            )
            issue, evidence, next_step = db.execute(f"""
                SELECT issue, evidence, next_step FROM {table} WHERE row_id = 'SUP-4103'
            """).fetchone()
            self.assertIn("order.updated", issue)
            self.assertIn("WH-7813", evidence)
            self.assertIn("delivery or connector logs", next_step)
            self.assertTrue(
                all(count == 0 for count in workflow.run(db).uncached_rows.values())
            )
            self.assertEqual(
                db.sql(f"""
                SELECT row_id, priority, severity_metric, severity_signal FROM {table}
                WHERE row_id IN ('SUP-4101', 'SUP-4102', 'SUP-4103', 'SUP-4104', 'SUP-4114')
                ORDER BY row_id
            """).fetchall(),
                [
                    ("SUP-4101", "P2", "Financial impact", "duplicate_charge"),
                    ("SUP-4102", "P2", "Access scope", "many_users_blocked"),
                    ("SUP-4103", "P2", "Data flow", "downstream_workflow_stopped"),
                    ("SUP-4104", "P1", "Service scope", "broad_unavailability"),
                    ("SUP-4114", "P4", "Triage evidence", "missing_details"),
                ],
            )
            self.assertEqual(workflow.outputs, ("summarize",))
            self.assertEqual(
                workflow.graph.incoming["summarize"][0].source, "severity_billing"
            )

    def test_yaml_rule_change_reuses_classifications_across_connections(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            path = str(directory / "test.duckdb")
            with duckdb.connect(path) as db:
                init_database(db)
                prepare_ticket_input(db, None)
                db.execute(MACROS.read_text())
                load_workflow(DEFAULT_DAG, SqlMacros("test-v1"), db=db).run(db)

            new_rules = directory / "modified.yaml"
            new_rules.write_text(
                DEFAULT_DAG.read_text().replace(
                    "= 'identity' AND TRY_CAST(decision_value(response, 'team', 'confidence') AS DOUBLE) >= 0.80",
                    "= 'identity' AND TRY_CAST(decision_value(response, 'team', 'confidence') AS DOUBLE) >= 0.60",
                )
            )
            with duckdb.connect(path) as db:
                prepare_ticket_input(db, None)
                db.execute(MACROS.read_text())
                run = self.run_with_raw(
                    db, load_workflow(new_rules, SqlMacros("test-v1"), db=db), "offline"
                )
                self.assertEqual(
                    {key: count for key, count in run.uncached_rows.items() if count},
                    {"severity_identity": 1, "summarize": 1},
                )
                prepare_handoffs(db, run)
                table = "support_handoffs"
                self.assertEqual(
                    db.execute(f"""
                    SELECT assigned_team FROM {table} WHERE row_id = 'SUP-4113'
                """).fetchone()[0],
                    "Identity & Access",
                )

    def test_stored_score_rubric_and_priority_mapping_can_change_independently(self):
        with duckdb.connect() as db:
            init_database(db)
            prepare_ticket_input(db, "SUP-4103")
            db.execute(MACROS.read_text())
            db.execute("""
                CREATE OR REPLACE TEMP MACRO assess_support_severity(ticket) AS
                struct_pack(severity_score := 2.49::DOUBLE, severity_signal := 'test_signal')
            """)
            models = SqlMacros("fractional-score-v1")
            first = load_workflow(DEFAULT_DAG, models, db=db).run(db)
            self.assertEqual(
                db.sql(
                    f"SELECT severity_score, priority FROM {first.context_tables['summarize']}"
                ).fetchall(),
                [(2.49, "P2")],
            )

            db.execute(
                "UPDATE severity_rubrics SET priority = 'P1' WHERE rubric_id = 'integrations' AND level = 2"
            )
            second = load_workflow(DEFAULT_DAG, models, db=db).run(db)
            self.assertEqual(
                db.sql(
                    f"SELECT priority FROM {second.context_tables['summarize']}"
                ).fetchall(),
                [("P1",)],
            )
            self.assertEqual(
                {k: v for k, v in second.uncached_rows.items() if v}, {"summarize": 1}
            )

            db.execute(
                "UPDATE severity_rubrics SET description = 'A revised high level' WHERE rubric_id = 'integrations' AND level = 2"
            )
            _, openai = load_model_profile(MODEL_CONFIG, "openai")
            severity_sql = (
                load_workflow(DEFAULT_DAG, openai, db=db)
                .graph.nodes["severity_integrations"]
                .sql
            )
            self.assertIn("A revised high level", severity_sql)

    def test_generic_model_nodes_emit_only_raw_response_and_row_id(self):
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db:
            path = Path(directory) / "raw.yaml"
            path.write_text("""
version: 1
entry: classify
source: SELECT * FROM (VALUES ('a', 3), ('b', 8)) t(row_id, value)
outputs: [followup]
nodes:
  classify:
    kind: model
    format: json
    expression: "json_object('accepted', value > 4, 'trace', json_array(value, 42))"
  followup:
    kind: model
    expression: "struct_pack(trace := variant_extract(response, 'trace'))"
edges:
  - {from: classify, to: followup, when: "CAST(variant_extract(response, 'accepted') AS BOOLEAN)"}
""")
            db.execute("CREATE SCHEMA shared")
            store = ResponseStore(db, "shared.node_history")
            store.ensure_table()
            writer = store.writer("offline")
            workflow = load_workflow(path)
            run = workflow.run(db, on_response=writer)
            self.assertEqual(
                db.table(run.tables["classify"]).columns, ["row_id", "response"]
            )
            self.assertEqual(
                db.table(run.tables["followup"]).columns, ["row_id", "response"]
            )
            row_id, dtype, payload = db.sql(f"""
                SELECT row_id, typeof(response), to_json(response) FROM {run.tables["followup"]}
            """).fetchall()[0]
            self.assertEqual(
                (row_id, dtype, json.loads(payload)),
                ("b", "VARIANT", {"trace": [8, 42]}),
            )
            self.assertTrue(
                all(count == 0 for count in workflow.run(db).uncached_rows.values())
            )

            alternate = Path(directory) / "second.yaml"
            alternate.write_text("dag_id: another_dag\n" + path.read_text())
            second = load_workflow(alternate).run(db, on_response=writer)
            self.assertEqual((run.dag_id, second.dag_id), ("raw", "another_dag"))
            self.assertEqual(
                db.sql("""
                SELECT dag_id, row_id, node FROM shared.node_history
                WHERE row_id = 'b' AND node = 'followup' ORDER BY dag_id
            """).fetchall(),
                [("another_dag", "b", "followup"), ("raw", "b", "followup")],
            )

    def test_yaml_compiler_runs_an_unrelated_graph(self):
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db:
            spec = Path(directory) / "scores.yaml"
            spec.write_text("""
version: 1
entry: score
source: fixture.scores
outputs: [large]
nodes:
  score: {kind: sql, query: 'SELECT *, value * 2 AS result FROM $input'}
  large: {kind: sql, query: 'SELECT * FROM $input'}
edges:
  - {from: score, to: large, when: 'result > 10'}
""")
            db.execute("CREATE SCHEMA fixture")
            db.execute("CREATE TABLE fixture.scores(row_id VARCHAR, value INTEGER)")
            db.execute("INSERT INTO fixture.scores VALUES ('a', 4), ('b', 9)")
            run = load_workflow(spec).run(db)
            self.assertEqual(self.rows(db, run, "large"), ["b"])
            self.assertIn("result > 10", "\n".join(run.sql))

    def test_first_match_and_fan_out_with_overlapping_and_null_conditions(self):
        edges = [
            Edge("route", "one", "score >= 5"),
            Edge("route", "two", "score >= 7"),
            Edge("route", "fallback"),
        ]
        with duckdb.connect() as db:
            for mode, second_branch in (("first_match", []), ("fan_out", ["a"])):
                with self.subTest(mode=mode):
                    nodes = [Node("route", "SELECT * FROM $input", routing=mode)]
                    nodes.extend(
                        Node(name, "SELECT * FROM $input")
                        for name in ("one", "two", "fallback")
                    )
                    run = Graph(nodes, edges, entry="route").run(
                        db,
                        "SELECT * FROM (VALUES ('a', 8), ('b', NULL), ('c', 3)) t(row_id, score)",
                    )
                    self.assertEqual(self.rows(db, run, "one"), ["a"])
                    self.assertEqual(self.rows(db, run, "two"), second_branch)
                    self.assertEqual(self.rows(db, run, "fallback"), ["b", "c"])

    def test_failed_cached_stage_can_be_retried(self):
        nodes = [
            Node("upstream", "SELECT * FROM $input", cache_version="1"),
            Node(
                "downstream",
                "SELECT *, unstable(row_id) AS result FROM $input",
                cache_version="1",
            ),
        ]
        graph = Graph(nodes, [Edge("upstream", "downstream")], entry="upstream")
        with duckdb.connect() as db:
            db.execute("CREATE TEMP MACRO unstable(id) AS error(id)::VARCHAR")
            with self.assertRaisesRegex(duckdb.InvalidInputException, "a"):
                graph.run(db, "SELECT 'a' AS row_id")
            db.execute("CREATE OR REPLACE TEMP MACRO unstable(id) AS upper(id)")
            run = graph.run(db, "SELECT 'a' AS row_id")
            self.assertEqual(run.uncached_rows, {"upstream": 0, "downstream": 1})

    def test_rejects_cycle(self):
        nodes = [Node(name, "SELECT * FROM $input") for name in ("start", "a", "b")]
        edges = [Edge("start", "a"), Edge("a", "b"), Edge("b", "a")]
        with self.assertRaises(CycleError):
            Graph(nodes, edges, entry="start")

    def test_profiles_select_the_expected_sql_protocol_and_models(self):
        with duckdb.connect() as db:
            init_database(db)
            name, openai = load_model_profile(MODEL_CONFIG, None)
            self.assertEqual(name, "openai")
            graph = load_workflow(DEFAULT_DAG, openai, db=db).graph
            routing_sql = graph.nodes["classify"].sql
            summary_sql = graph.nodes["summarize"].sql
            self.assertIn("ai_provider_call(json_object(", routing_sql)
            self.assertIn("api := 'decisions'", routing_sql)
            self.assertIn("'model', 'gpt-6-luna'", routing_sql)
            severity_sql = graph.nodes["severity_integrations"].sql
            self.assertIn("ai_provider_call(json_object(", severity_sql)
            self.assertIn('"type": "score", "name": "severity_score"', severity_sql)
            self.assertIn('"type": "choice", "name": "severity_signal"', severity_sql)
            self.assertIn("Integration setup question", severity_sql)
            self.assertIn(
                "downstream_workflow_stopped", graph.nodes["severity_integrations"].sql
            )
            self.assertIn("ai_provider_call(ai_completion_request_json(", summary_sql)
            self.assertIn("provider := 'openai', model := 'gpt-6-luna'", summary_sql)

            _, jev = load_model_profile(MODEL_CONFIG, "jev")
            self.assertIn(
                "provider := 'typesafe'",
                load_workflow(DEFAULT_DAG, jev, db=db).graph.nodes["classify"].sql,
            )

            _, anthropic = load_model_profile(MODEL_CONFIG, "anthropic")
            routing_sql = (
                load_workflow(DEFAULT_DAG, anthropic, db=db).graph.nodes["classify"].sql
            )
            self.assertIn("ai_extract_record(", routing_sql)
            self.assertIn("provider := 'anthropic'", routing_sql)
            self.assertIn('"team_confidence"', routing_sql)

    def test_anthropic_structured_decisions_validate_numeric_bounds_locally(self):
        _, anthropic = load_model_profile(MODEL_CONFIG, "anthropic")
        spec = {
            "kind": "decision",
            "input": "ticket",
            "choices": {"team": {"billing": "Billing"}},
            "scores": {"severity_score": ["Low", "Medium", "High"]},
        }
        sql = anthropic.expression(spec)
        self.assertNotIn('"minimum"', sql)
        self.assertNotIn('"maximum"', sql)
        self.assertIn("Return a number from 0 through 1, inclusive.", sql)
        self.assertIn("Return a number from 0 through 2, inclusive.", sql)
        with duckdb.connect() as db:
            db.execute("""
                CREATE MACRO ai_extract_record(payload, schema, provider := '', model := '')
                AS struct_pack(
                    team := 'billing',
                    team_confidence := (split_part(payload, chr(10), -1)::JSON->>'confidence')::DOUBLE,
                    severity_score := (split_part(payload, chr(10), -1)::JSON->>'score')::DOUBLE
                )
            """)
            query = f"SELECT {sql} FROM (SELECT ? AS ticket)"
            valid = {"confidence": 0.9, "score": 1.5}
            response = db.execute(query, [json.dumps(valid)]).fetchone()[0]
            self.assertEqual(response["severity_score"], 1.5)
            for invalid in (
                {"confidence": 1.1, "score": 1.5},
                {"confidence": 0.9, "score": 3},
            ):
                with self.assertRaisesRegex(
                    duckdb.InvalidInputException, "outside its expected range"
                ):
                    db.execute(query, [json.dumps(invalid)]).fetchone()

    def test_profile_accepts_distinct_base_urls_and_rejects_url_credentials(self):
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db:
            init_database(db)
            path = Path(directory) / "profiles.yaml"
            path.write_text("""
version: 1
default_profile: gateway
profiles:
  gateway:
    decision:
      provider: systemone
      model: choice-test
      base_url: https://route.example/v1/systemone
      secret: route_auth
    record:
      provider: openai_compatible
      model: summary-test
      base_url: https://summary.example/v1
""")
            _, profile = load_model_profile(path, None)
            graph = load_workflow(DEFAULT_DAG, profile, db=db).graph
            routing_sql = graph.nodes["classify"].sql
            summary_sql = graph.nodes["summarize"].sql
            self.assertIn(
                "base_url := 'https://route.example/v1/systemone'", routing_sql
            )
            self.assertIn("secret := 'route_auth'", routing_sql)
            self.assertIn("base_url := 'https://summary.example/v1'", summary_sql)
            self.assertNotIn("route_auth", summary_sql)
            with self.assertRaisesRegex(ValueError, "Unknown model profile"):
                load_model_profile(path, "missing")
        with self.assertRaisesRegex(ValueError, "without credentials"):
            Endpoint("openai", "test", base_url="https://user:password@example.com/v1")

    @staticmethod
    def run_with_raw(db, workflow, profile):
        return workflow.run(
            db, on_response=ResponseStore(db, INFERENCE_TABLE).writer(profile)
        )

    @staticmethod
    def rows(db, run, node):
        table = run.tables[node]
        return [
            row[0]
            for row in db.sql(f"SELECT row_id FROM {table} ORDER BY row_id").fetchall()
        ]


if __name__ == "__main__":
    unittest.main()
