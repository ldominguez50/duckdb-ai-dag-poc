# DAG authoring manual

Define your workflow in YAML and run it from Python. Each node processes rows in DuckDB, and edges decide where each row goes next. A DAG has no loops.

## Build and run your first DAG

From the repository root, run `uv sync --locked` with Python 3.11 or later. Save this example as `workflows/queue_review.yaml`. It uses a SQL score to send each row to the urgent or standard queue and runs without API keys.

```yaml
version: 1
dag_id: queue_review
source: queue_input
entry: score
outputs: [urgent, standard]
nodes:
  score:
    kind: expression
    format: json
    expression: "json_object('score', urgency * 2)"
  urgent:
    kind: sql
    query: "SELECT *, 'urgent' AS queue FROM $input"
  standard:
    kind: sql
    query: "SELECT *, 'standard' AS queue FROM $input"
edges:
  - from: score
    to: urgent
    when: "TRY_CAST(variant_extract(response, 'score') AS INTEGER) >= 10"
  - from: score
    to: standard
    otherwise: true
```

Run this from the repository root to try the workflow with two sample rows.

```sh
uv run python - <<'PY'
from pathlib import Path

import duckdb

from lib import ResponseStore, load_workflow

with duckdb.connect() as db:
    db.execute("""
        CREATE TEMP TABLE queue_input AS
        SELECT * FROM (VALUES ('A', 7), ('B', 2)) AS items(row_id, urgency)
    """)
    store = ResponseStore(db, "inference")
    store.ensure_table()

    workflow = load_workflow(Path("workflows/queue_review.yaml"), db=db)
    run = workflow.run(db, on_response=store.writer("offline"))

    for name in workflow.outputs:
        print(name, db.sql(f"""
            SELECT row_id, queue FROM {run.tables[name]} ORDER BY row_id
        """).fetchall())
PY
```

Expected output

```text
urgent [('A', 'urgent')]
standard [('B', 'standard')]
```

## Workflow fields

| Field | What to set |
| --- | --- |
| `version` | Set to `1`. |
| `dag_id` | Optional name used in run history. Defaults to the filename without its extension. |
| `source` | A DuckDB table, view, or SQL query that supplies the input rows. |
| `entry` | The node that receives the source rows. It must be the only node with no incoming edges. |
| `outputs` | One or more node names you plan to read as results. |
| `nodes` | Each node's name and settings, including its required `kind`. |
| `edges` | Connections between declared nodes, in routing order. Use `edges: []` for a single-node workflow. |

`load_workflow` checks the YAML before compiling it. Errors identify the field to fix, such as `nodes.summarize.structured_output.schema` for a missing schema with a live backend or `edges.0` for an invalid first edge. Quote values like `"on"` or `"123"` when you want YAML to read them as text.

Every input row needs a unique, non-null `row_id`. If your table already has a unique ID, give it that name in the source query.

```yaml
source: >-
  SELECT ticket_id AS row_id, subject, message
  FROM support_tickets
  WHERE business_impact IS NOT NULL
```

Rows reach an exit when they arrive at a node with no outgoing edges. Use `outputs` to name the results you plan to read, including intermediate nodes if needed. The runner follows the edges and makes every node's result available in `run.tables`.

## Node types

| `kind` | Use it to | Main fields |
| --- | --- | --- |
| `sql` | Filter, join, or reshape rows. | `query` |
| `expression` | Save the result of a SQL expression in `response` for each row. | `expression`, optional `format` |
| `decision` | Pick a label or assign a score. | `input`, `choices` or `scores` for live runs |
| `structured_output` | Extract or generate named fields using a schema. | `input`, `instructions` and `schema` for live runs |

Put each example under a node name in `nodes`. For offline decision and structured output nodes, set `offline_macro` to a SQL macro you register on the connection.

Existing YAML can still use `model` for `expression` and `record` for `structured_output`.

### SQL nodes

Read incoming rows with `FROM $input`. This query drops tickets with a missing message and adds a lowercase subject for later steps. Keep one row per `row_id` and include any columns that later nodes or edge conditions need.

```yaml
kind: sql
query: |
  SELECT row_id, subject, message, lower(subject) AS subject_lower
  FROM $input
  WHERE message IS NOT NULL
```

Write `$$` for a literal dollar sign in a SQL node's query.

### Expression nodes

An expression can be a simple SQL calculation, like the outage check below, or a SQL function that calls a model. The node saves one result per row in the `response` column.

```yaml
kind: expression
format: value
expression: "struct_pack(escalate := contains(subject_lower, 'outage'))"
```

The default `format: value` converts SQL values such as numbers and structs directly to `VARIANT`. Use `format: json` when the expression returns JSON you want to read as structured data.

### Decision nodes

Use `input` to pick what the model sees. Define allowed labels and descriptions under `choices`, or use `scores` to look up scoring guides in DuckDB. You can use both with distinct field names.

```yaml
kind: decision
input: "json_object('subject', subject, 'message', message)::VARIANT"
choices:
  queue:
    billing: Invoices, charges, or refunds.
    support: Product usage or technical issues.
scores:
  urgency_score: {table: review_rubrics, rubric: urgency}
offline_macro: classify_queue
```

Create the rubric table before calling `load_workflow(..., db=db)`. It needs columns named `rubric_id`, `level`, and `description`. Each rubric needs 2–10 levels numbered consecutively from 0.

| `rubric_id` | `level` | `description` |
| --- | --- | --- |
| `urgency` | 0 | No confirmed blocker. |
| `urgency` | 1 | Work is blocked and a workaround exists. |
| `urgency` | 2 | Work is blocked and no workaround exists. |

Decision responses vary by backend. The support demo reads labels, confidence, and scores through its `decision_value(response, field, attribute)` macro. Register the macro on your connection to reuse it. [See the macro definition](../sql/support_views.sql).

### Structured output nodes

Use `instructions` to tell the model what to do and `schema` to describe the result as JSON Schema. This example reads `queue` from a decision response that stores it as a top-level field.

```yaml
kind: structured_output
derive:
  assigned_queue: "variant_extract_string(response, 'queue')"
input: "json_object('queue', assigned_queue, 'message', message)::VARIANT"
instructions: Write a one-sentence handoff for the assigned queue.
schema:
  type: object
  additionalProperties: false
  properties:
    handoff: {type: string}
  required: [handoff]
response_context: [assigned_queue]
offline_macro: write_queue_handoff
```

### Options for saving responses

`expression`, `decision`, and `structured_output` share these optional fields.

| Field | What it does |
| --- | --- |
| `derive` | Adds columns from SQL expressions before the node computes its response. |
| `context` | Adds fixed string columns and saves them in `node_context` when using `ResponseStore`. |
| `response_context` | Names other columns for `ResponseStore` to save in `node_context`. |
| `revision` | Defaults to `1`. Change it to refresh cached results after a change such as editing a macro without renaming it. |

Each of these nodes writes its result to `response` and passes the other columns along. To keep an earlier response, copy it to a new column with `derive` or a SQL node before the next response replaces it. The runner reserves `response`, `model_result`, and `__dag_key`.

### Run decisions and structured output offline or live

- **Offline**. Register the SQL macros on the same connection you use to run the workflow. Each `offline_macro` takes the node's `input` as its only argument and returns a value such as a struct. Pass `SqlMacros(revision="queue-macros-v1")` as the second argument to `load_workflow`. Update that revision when you edit the macros. [See the demo macros](../sql/support_macros.sql).
- **Live**. Configure credentials and run `INSTALL ai FROM community` and `LOAD ai` on the same DuckDB connection. Call `name, backend = load_model_profile(Path("config/models.yaml"), name=None)` and pass `backend` as the second argument to `load_workflow`. You can use `name` to label saved responses with `ResponseStore.writer(name)`. [See the live setup](../README.md#live-model-profiles).

## Edges and conditions

Each edge has `from` and `to`, plus either `when` or `otherwise: true`.

```yaml
edges:
  - from: classify
    to: billing
    when: "variant_extract_string(response, 'queue') = 'billing'"
  - from: classify
    to: general
    otherwise: true
```

- `when` is a SQL condition on the row produced by the `from` node. It can use any column still present in that row, including `response`. Only `TRUE` matches.
- Set `routing` on the `from` node. The default `first_match` picks the first match in YAML order. `fan_out` sends the row down every matching edge.
- Put `otherwise: true` last among edges from the same node. It catches rows that match none of the conditions. As the only outgoing edge, it sends every row to the next node. Without a fallback, unmatched rows stop at the current node.
- Use one edge from a node to any given destination. Combine alternative conditions with SQL `OR`.

### Bring branches back together

When several branches feed one node, DuckDB stacks the rows with `UNION ALL BY NAME`. Use compatible types for shared columns. DuckDB fills missing columns with `NULL`.

The receiving node checks that every incoming `row_id` is unique and non-null before running its query. If fan-out sends the same ID down parallel branches, keep the branch outputs separate or assign distinct IDs before they rejoin. To read the results side by side, join the separate outputs by `row_id` after the run.

## Read results and debug a run

On a long-lived connection, scope each run with a context manager. Fetch results before leaving the block.

```python
with workflow.run(db, cache_namespace="development") as run:
    for name in workflow.outputs:
        print(db.execute(f"SELECT * FROM {run.tables[name]}").fetchall())
```

Alternatively, call `run.close()` before closing the connection. Closing a run releases its result tables, views and routes. Other runs and caller tables remain available. Scratch tables are released during execution, and a failed run cleans up its temporary objects automatically.

Pass `cache=False` to `workflow.run` or `graph.run` to skip cache reads and writes. SQL-only graphs without cache versions also avoid creating the `dag` schema. For a read-only database, omit persistent response writers and use read-only workflow queries. The runner manages its own stage transactions, so start outside an active transaction.

Cache entries include full rows. Reuse requires matching namespace (default `default`), DAG ID, node name, SQL, revision, input and output schemas, and row content. Bump the revision when external data or macro behavior changes without changing those inputs. The new cache format ignores previous POC cache tables and leaves them intact. Expect a cold first run, including new model calls for live profiles.

| Field | Contents |
| --- | --- |
| `run.tables[node]` | A SQL node's full result, or the `row_id` and `response` columns from an expression, decision, or structured output node. |
| `run.context_tables[node]` | The full result, including the columns used by edge conditions. |
| `run.routes[node]` | Which edge each row took. `edge_index` starts at 0 for each node. With no fallback, unmatched rows have a null index in `first_match` and no route entry in `fan_out`. |
| `run.uncached_rows[node]` | How many responses the node computed without using cached results. |
| `run.sql` | SQL statements the runner executed, in order. |

Use a DuckDB file to keep the cache and saved responses after closing the connection. `ResponseStore` saves responses from expression, decision, and structured output nodes, including intermediate results and cached responses. Nodes commit separately, so history can contain partial runs. Filter by `dag_id` and `run_id` and check that the outputs you expect are present.

If a row takes an unexpected route, check its values in `run.context_tables` and try the `when` condition on that row. If DuckDB can't resolve a name, check that the column, table, macro, or function is available on the same connection. Use YAML you trust because its SQL runs with the connection's privileges.

## Repository examples

- [Ticket triage](../workflows/support_tickets.yaml) routes tickets by label and confidence, applies a team-specific scoring guide, and writes a handoff.
- [Incident enrichment](../workflows/support_incidents.yaml) reads a decision response and uses it to write an incident note.
- [Demo runner](../demo.py) prepares the input tables and runs the two support workflows in order.
