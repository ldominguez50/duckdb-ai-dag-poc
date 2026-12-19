import tempfile
import unittest
from pathlib import Path

import duckdb
import yaml
from pydantic import ValidationError

from demo import MODEL_CONFIG
from lib import SqlMacros, load_model_profile, load_workflow


class WorkflowValidationTests(unittest.TestCase):
    def test_validation_errors_point_to_yaml_fields(self):
        _, live = load_model_profile(MODEL_CONFIG, "openai")
        summary = {
            "kind": "structured_output",
            "input": "row_id",
            "instructions": "Summarize the ticket.",
        }
        cases = (
            (None, {"version": "1"}, ("version",)),
            (None, {"outputs": ["missing"]}, ("outputs",)),
            (
                None,
                {"edges": [{"from": "summarize", "to": "summarize"}]},
                ("edges", 0),
            ),
            (
                None,
                {"edges": [{"from": "summarize", "to": "summarize",
                            "when": "TRUE", "otherwise": True}]},
                ("edges", 0),
            ),
            (None, {"nodes": {"summarize": {"kind": "other"}}}, ("nodes", "summarize")),
            (
                None,
                {"nodes": {"summarize": {"kind": "sql", "routing": "first-match"}}},
                ("nodes", "summarize", "sql", "routing"),
            ),
            (
                None,
                {"nodes": {"summarize": {"kind": "expression", "expression": 5}}},
                ("nodes", "summarize", "expression", "expression"),
            ),
            (
                live,
                {"nodes": {"summarize": summary}},
                ("nodes", "summarize", "structured_output", "schema"),
            ),
            (
                live,
                {"nodes": {"summarize": {**summary, "scheam": {"type": "object"}}}},
                ("nodes", "summarize", "structured_output", "scheam"),
            ),
            (
                SqlMacros("test"),
                {"nodes": {"summarize": {"kind": "decision", "input": "row_id"}}},
                ("nodes", "summarize", "decision", "offline_macro"),
            ),
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "workflow.yaml"
            for backend, changes, location in cases:
                with self.subTest(location=location):
                    path.write_text(yaml.safe_dump(self.spec(**changes)), encoding="utf-8")
                    with self.assertRaises(ValidationError) as error:
                        load_workflow(path, backend)
                    locations = [item["loc"] for item in error.exception.errors()]
                    self.assertIn(location, locations)
                    self.assertIn(f"Workflow file: {path}", error.exception.__notes__)

    def test_offline_structured_output_only_needs_input_and_macro(self):
        node = {
            "kind": "structured_output",
            "input": "row_id",
            "offline_macro": "summarize_ticket",
        }
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db:
            path = Path(directory) / "workflow.yaml"
            path.write_text(yaml.safe_dump(self.spec(nodes={"summarize": node})), encoding="utf-8")
            db.execute("CREATE TEMP MACRO summarize_ticket(id) AS struct_pack(summary := id)")
            run = load_workflow(path, SqlMacros("test")).run(db)
            result = db.sql(f"""
                SELECT variant_extract_string(response, 'summary')
                FROM {run.tables['summarize']}
            """)
            self.assertEqual(result.fetchall(), [("ticket",)])

    def test_custom_backend_receives_its_workflow_settings(self):
        class CustomBackend:
            revision = "test"

            def expression(self, spec):
                return spec["custom_expression"]

            def returns_provider_json(self, kind):
                return False

        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as db:
            path = Path(directory) / "workflow.yaml"
            node = {"kind": "structured_output", "custom_expression": "upper(row_id)"}
            spec = self.spec(nodes={"summarize": node})
            path.write_text(yaml.safe_dump(spec), encoding="utf-8")
            run = load_workflow(path, CustomBackend()).run(db)
            output = db.sql(f"SELECT response::VARCHAR FROM {run.tables['summarize']}")
            self.assertEqual(output.fetchall(), [("TICKET",)])

    @staticmethod
    def spec(**changes):
        return {
            "version": 1,
            "source": "SELECT 'ticket' AS row_id",
            "entry": "summarize",
            "nodes": {"summarize": {"kind": "sql", "query": "SELECT * FROM $input"}},
            "outputs": ["summarize"],
            "edges": [],
            **changes,
        }
