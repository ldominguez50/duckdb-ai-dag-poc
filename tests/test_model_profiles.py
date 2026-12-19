"""Verify model profile configuration and SQL without provider credentials."""

import json
import tempfile
import unittest
from pathlib import Path

import duckdb

from demo import DEFAULT_DAG, INCIDENT_DAG, MODEL_CONFIG, prepare_ticket_input
from lib import Endpoint, Graph, ResponseStore, load_model_profile, load_workflow
from setup_demo import INFERENCE_TABLE, init_database


class ModelProfileTests(unittest.TestCase):
    def test_configured_default_profile(self):
        name, profile = load_model_profile(MODEL_CONFIG, None)
        self.assertEqual(name, "openai")
        self.assertEqual(profile, load_model_profile(MODEL_CONFIG, "openai")[1])

    def test_renamed_node_kinds_preserve_sql_and_cache_versions(self):
        spec = """
version: 1
entry: score
source: SELECT 'example' AS row_id, 4 AS urgency
outputs: [summarize]
nodes:
  score:
    kind: expression
    expression: "urgency * 2"
  summarize:
    kind: structured_output
    input: "json_object('score', response)"
    instructions: Write a short summary.
    schema: {type: object}
edges:
  - {from: score, to: summarize, otherwise: true}
"""
        _, profile = load_model_profile(MODEL_CONFIG, "openai")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "example.yaml"
            path.write_text(spec)
            renamed = load_workflow(path, profile)
            path.write_text(
                spec.replace("kind: expression", "kind: model").replace(
                    "kind: structured_output", "kind: record"
                )
            )
            legacy = load_workflow(path, profile)
            self.assertEqual(renamed.graph.nodes, legacy.graph.nodes)

    def test_all_profiles_compile_both_demo_workflows(self):
        profiles = (
            ("openai", "native", "openai", "gpt-6-luna", "openai", "gpt-6-luna"),
            ("jev", "native", "typesafe", "jev-latest", "openai", "gpt-6-luna"),
            (
                "anthropic",
                "structured",
                "anthropic",
                "claude-haiku-5-5",
                "anthropic",
                "claude-haiku-5-5",
            ),
            ("ollama", "native", "ollama", "nimble", "ollama", "llama3.2"),
        )
        with duckdb.connect() as db:
            init_database(db)
            for (
                name,
                mode,
                decisions,
                decision_model,
                records,
                record_model,
            ) in profiles:
                with self.subTest(profile=name):
                    actual, profile = load_model_profile(MODEL_CONFIG, name)
                    self.assertEqual(actual, name)
                    self.assertEqual(profile.decision_mode, mode)
                    self.assertEqual(
                        profile.decision, Endpoint(decisions, decision_model)
                    )
                    self.assertEqual(profile.record, Endpoint(records, record_model))

                    triage = load_workflow(DEFAULT_DAG, profile, db=db).graph.nodes
                    incidents = load_workflow(INCIDENT_DAG, profile, db=db).graph.nodes
                    for node in (
                        triage["classify"],
                        triage["severity_integrations"],
                        incidents["assess_incident"],
                    ):
                        self.assertIn(f"provider := '{decisions}'", node.sql)
                        if decisions == "openai":
                            self.assertIn("api := 'decisions'", node.sql)
                            self.assertIn(f"'model', '{decision_model}'", node.sql)
                        elif mode == "native":
                            self.assertIn("ai_decide(", node.sql)
                            self.assertIn(f"model := '{decision_model}'", node.sql)
                        else:
                            self.assertIn("ai_extract_record(", node.sql)
                            self.assertIn(f"model := '{decision_model}'", node.sql)
                    severity = triage["severity_integrations"].sql
                    self.assertIn("severity_score", severity)
                    self.assertIn("Integration setup question", severity)
                    self.assertIn("downstream_workflow_stopped", severity)

                    for node in (triage["summarize"], incidents["write_incident_note"]):
                        self.assertIn(
                            f"provider := '{records}', model := '{record_model}'",
                            node.sql,
                        )
                        if records == "openai":
                            self.assertIn(
                                "ai_provider_call(ai_completion_request_json(", node.sql
                            )
                            self.assertIn("api := 'chat'", node.sql)
                        else:
                            self.assertIn("ai_extract_record(", node.sql)

    def test_openai_decision_preserves_raw_score_distribution(self):
        _, profile = load_model_profile(MODEL_CONFIG, "openai")
        probabilities = [
            {"label": str(level), "value": level, "probability": probability}
            for level, probability in enumerate([0.0, 0.0, 0.1, 0.9])
        ]
        answer = {
            "type": "score",
            "name": "severity_score",
            "score": 2.9,
            "confidence": 0.9,
            "probabilities": probabilities,
        }
        with duckdb.connect() as db:
            init_database(db)
            prepare_ticket_input(db, "SUP-4104")
            db.execute(
                "CREATE TEMP TABLE provider_fixture AS SELECT ?::JSON AS answer",
                [json.dumps(answer)],
            )
            db.execute("""
                CREATE TEMP MACRO ai_provider_call(request, provider := '', base_url := '', api := '')
                AS json_object(
                    'answers', json_array((SELECT answer FROM provider_fixture)),
                    'request', request::JSON,
                    'api', api
                )::VARCHAR
            """)
            workflow = load_workflow(DEFAULT_DAG, profile, db=db)
            node = workflow.graph.nodes["severity_reliability"]
            store = ResponseStore(db, INFERENCE_TABLE)
            run = Graph([node], [], entry=node.name).run(
                db,
                workflow.source_sql,
                dag_id=workflow.dag_id,
                on_response=store.writer("openai"),
            )
            raw, dtype = db.execute(
                "SELECT to_json(response), typeof(response) FROM inference WHERE run_id = ?",
                [run.run_id],
            ).fetchone()

        self.assertEqual(dtype, "VARIANT")
        response = json.loads(raw)
        self.assertEqual(response["answers"], [answer])
        self.assertEqual(response["api"], "decisions")
        self.assertEqual(response["request"]["model"], profile.decision.model)
        questions = {
            question["name"]: question for question in response["request"]["questions"]
        }
        self.assertEqual(questions["severity_signal"]["type"], "choice")
        score = questions["severity_score"]
        self.assertEqual(score["type"], "score")
        self.assertEqual(
            [level["label"] for level in score["levels"]], ["0", "1", "2", "3"]
        )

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

    def test_rejects_invalid_profile_definitions(self):
        invalid_configs = (
            ("version: 2", "Only model configuration version 1"),
            (
                "version: 1\ndefault_profile: test\nprofiles: {test: {decision: {provider: openai, model: sample}}}",
                "must define decision and structured output endpoints",
            ),
            (
                """version: 1
default_profile: test
profiles:
  test:
    decision_mode: unsupported
    decision: {provider: openai, model: sample}
    record: {provider: openai, model: sample}
""",
                "decision_mode must be",
            ),
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "profiles.yaml"
            for config, error in invalid_configs:
                with self.subTest(error=error):
                    path.write_text(config)
                    with self.assertRaisesRegex(ValueError, error):
                        load_model_profile(path, None)
