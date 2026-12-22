# DuckDB AI DAG PoC

Define workflows that combine SQL, decision models, and structured LLM output in YAML. A Python runner compiles the graph into SQL and executes it on one DuckDB connection. SQL predicates route each input row through the graph, and expression, decision, and structured output nodes return DuckDB `VARIANT` values.

The included demo triages support tickets and checks them against a synthetic incident catalog. The default offline profile uses deterministic DuckDB macros, so you can try both workflows without API keys or the AI extension.

## Quickstart

From the repository root, with Python 3.11 or later and `uv` installed:

```sh
uv sync --locked
uv run python setup_demo.py
uv run python demo.py --ticket SUP-4103 SUP-4104
```

Setup creates `support.duckdb` and imports 14 synthetic tickets, five severity rubrics, and three incident records. Omit `--ticket` to process every ticket. Pass `--db PATH` to both scripts to use a different database. Pass `--show-sql` to `demo.py` to inspect the generated stage and routing SQL.

| Ticket | Offline triage | Incident enrichment |
| --- | --- | --- |
| `SUP-4103` | Integrations, P2 | The ticket's HTTP 401 signature error differs from the active HTTP 429 incident. |
| `SUP-4104` | Platform Reliability, P1 | The ticket matches reporting outage `INC-2601`. |

## How the demo works

```mermaid
flowchart LR
    Tickets[(Support tickets)] --> Route
    subgraph Triage [Ticket triage DAG]
        Route[Route to queue] --> Severity[Score severity with queue rubric]
        Severity --> Handoff[Write structured handoff]
    end
    Handoff --> Match
    Catalog[(Incident catalog)] --> Match
    subgraph Enrichment [Incident enrichment DAG]
        Match[Assess incident match] --> Note[Write agent guidance]
    end
```

- [Ticket triage](workflows/support_tickets.yaml) chooses a support queue with a decision node. Conditional edges select the queue's severity rubric or fall back to Manual Triage. Each branch converges on a structured handoff with the issue, impact, evidence, and first check. Edit the `severity_rubrics` table to change the scoring descriptions and priority labels.
- [Incident enrichment](workflows/support_incidents.yaml) assesses the ticket against the newest active incident in its assigned queue and writes evidence and a next action. The demo prepares the enrichment input from the current triage run and the `support_incidents` table.

Both DAGs append their decisions and structured responses to the same `inference` table. The table records `dag_id`, `run_id`, `row_id`, `profile`, `node`, the raw `response VARIANT`, optional `node_context`, and `inferred_at`. A repeat run appends fresh history even when the responses come from cache. Intermediate stage tables, output views, and routing tables are available only on the running connection. The `dag` schema keeps the reusable cache between connections.

Two SQL views in the demo unpack the raw results. `ticket_inference` returns the latest complete triage per ticket. `ticket_incident_inference` returns the latest complete incident assessment and guidance per ticket. Each view picks the latest complete run of its own DAG. New triage runs store the assigned priority in `node_context`, and incident runs record the parent `triage_run_id`. Join on both ticket and triage run to pair matching results. Earlier runs fall back to the current rubric label and have a null parent ID where lineage was never recorded.

Open `support.duckdb` in a DuckDB client to query the results.

```sql
SELECT dag_id, run_id, node, response
FROM inference
WHERE row_id = 'SUP-4104'
ORDER BY inferred_at;

SELECT t.ticket_id, t.assigned_team, t.priority, i.incident_id, i.agent_action
FROM ticket_inference AS t
LEFT JOIN ticket_incident_inference AS i
  ON i.ticket_id = t.ticket_id AND i.triage_run_id = t.run_id
WHERE t.ticket_id IN ('SUP-4103', 'SUP-4104')
ORDER BY t.ticket_id;
```

## Live model profiles

[Model profiles](config/models.yaml) configure decision and structured-output endpoints separately. Use `--profile NAME` to select a profile, `--live` to select the configured default, or `--model-config PATH` to use another profile file.

| Profile | Decision endpoint | Structured output endpoint |
| --- | --- | --- |
| `openai` (default) | OpenAI Decisions, including native severity scoring | OpenAI |
| `jev` | TypeSafe Jev | OpenAI |
| `anthropic` | Anthropic structured decisions | Anthropic |
| `ollama` | Local Ollama | Local Ollama |

Live mode loads the DuckDB AI community extension. Configure credentials in the environment or reference a named DuckDB secret in the profile. With `OPENAI_API_KEY` set and access to the configured model and Decisions endpoint, run:

```sh
uv run python demo.py --profile openai --ticket SUP-4103 SUP-4104
```

Hosted profiles send the selected model inputs to their configured endpoints. Those inputs can include ticket text and incident details. The bundled data is synthetic.

## Where a shared DAG runtime helps

Teams can reuse the same runner when their workflows begin with rows from a table or view and combine SQL checks, decisions, and structured model output. Each workflow supplies a YAML definition and can expose its results through a SQL view over the shared inference history.

| Use case | Example workflow |
| --- | --- |
| Support operations | Route tickets, score severity against a team rubric, and write a handoff with relevant incident context. |
| Data quality triage | Run SQL checks, classify the exceptions, and write a summary with the affected records and suggested owner. |
| Invoice review | Extract invoice fields, match them against purchase orders, and send discrepancies to a review queue. |
| Document intake | Classify incoming documents, extract fields using a type-specific schema, and flag records with missing information. |

### Common infrastructure

A production deployment could set up the following once and reuse it across workflows.

| Shared component | What it handles |
| --- | --- |
| One Lambda worker and deployment pipeline | Package DuckDB and the runner, then load a versioned workflow by `dag_id`. |
| One scheduler or job queue | Dispatch runs and apply the same retry and failure-handling policies. |
| PostgreSQL connection and result storage | Read bounded batches and store run status and raw node responses durably. |
| Model profiles, credentials, and monitoring | Reuse endpoint configuration and collect logs and metrics tagged by DAG and run. |

A new workflow using supported node types would supply its YAML, input relation, output view, and trigger configuration. The current PoC demonstrates the shared runner and inference storage locally in DuckDB.

The [enterprise DAG service architecture](docs/enterprise-dag-service.md) describes how teams could register workflows and run them through a shared Lambda worker backed by Postgres.

## Build another DAG

The [DAG authoring manual](docs/dag-authoring.md) covers workflow YAML, node configuration, entry and exit points, routing, and how to run and inspect a custom DAG.

The runner supports `sql`, `expression`, `decision`, and `structured_output` nodes. Provide a source table or view with a unique, non-null `row_id`. Use `when` on edges for SQL predicates and `otherwise: true` for a fallback. First-match routing follows declaration order, and fan-out sends a row along every matching edge.

Save this example as `example.yaml` at the repo root. It uses a SQL expression to demonstrate the same `VARIANT` response and persistence contract without a provider.

```yaml
version: 1
dag_id: queue_score
source: queue_input
entry: score
outputs: [score]
nodes:
  score:
    kind: expression
    format: json
    expression: "json_object('score', urgency * 2)"
edges: []
```

```python
from pathlib import Path

import duckdb

from lib import ResponseStore, load_workflow

with duckdb.connect() as db:
    db.execute("CREATE TABLE queue_input AS SELECT 'example' AS row_id, 4 AS urgency")
    store = ResponseStore(db, "inference")
    store.ensure_table()

    workflow = load_workflow(Path("example.yaml"), db=db)
    run = workflow.run(db, on_response=store.writer("offline"))
    print(db.execute("SELECT row_id, response FROM inference").fetchall())
```

For `decision` and `structured_output` nodes, pass a backend from `load_model_profile` or implement `ModelBackend`. An `expression` node can call any trusted DuckDB function that returns one value per input. Use `format: json` for serialized JSON output. Use `response_context` to save selected columns alongside the raw response in `node_context`. Each node commits its responses independently, so earlier stages can remain in the database if a later stage fails. The runner executes SQL from workflow files with the privileges of its DuckDB connection. Use workflow definitions you trust.

## Repository layout

| Path | Contents |
| --- | --- |
| [`lib/`](lib/) | Reusable graph executor, YAML compiler, model adapters, and response storage |
| [`workflows/`](workflows/) | Two support demo DAGs |
| [`config/`](config/) | Model profile configuration |
| [`data/`](data/) | Synthetic JSONL fixtures for tickets, severity rubrics, and incidents |
| [`sql/`](sql/) | Offline demo macros and the SQL views that unpack raw responses |
| [`setup_demo.py`](setup_demo.py) and [`demo.py`](demo.py) | Database initialization and demo entry points |
| [`tests/`](tests/) | Offline tests for the runner, storage, and demo |

This is a source-based proof of concept. Run it from a checkout with a local DuckDB database.

## Tests

```sh
uv run python -m unittest -v
```

The test suite runs without API keys or live inference.
