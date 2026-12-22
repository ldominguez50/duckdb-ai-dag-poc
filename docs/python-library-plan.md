# Python library release plan

Ship an embedded DuckDB workflow runner for trusted SQL and YAML. The first release should let a Python application bring its own connection, execute a workflow offline, consume named results, and optionally persist responses. Keep the [enterprise service](enterprise-dag-service.md) as a downstream consumer. Its registry, queue, Postgres integration, credentials and retry policy belong to the host.

## What the POC proves

[Workflow validation](../lib/workflow_spec.py) and [compilation](../lib/workflow.py) turn SQL, expression, decision and structured output nodes into a graph. Table-backed scores are read at load time. The [executor](../lib/graph.py) visits nodes in topological order and routes batches by row ID using first-match or fan-out predicates. Fan-in stacks rows by column name and requires unique, non-null input IDs. Model stages expose row ID and response while retaining context for routing and persistence.

| Dimension | Evidence | Release decision |
| --- | --- | --- |
| Reusability | The tests execute an unrelated graph and a custom backend. The [backend protocol](../lib/models.py) generates SQL. The [writer](../lib/storage.py) consumes a callback inside each stage transaction. | Keep both interfaces. Separate path reading, validation and connection-dependent compilation. Let callers retrieve declared outputs directly. |
| Portability | The caller supplies a connection. Execution relies on DuckDB VARIANT, temporary relations, macros and DuckDB SQL. Live extension setup lives in demo.py. | Target Python applications with DuckDB. Keep offline execution independent of extension downloads. Document and test live setup separately. Defer other SQL engines. |
| Lightness | The executor uses graphlib and set-based SQL. Rich is only used by the demo. Stages copy inputs, routed rows and cache intermediates. Run retains generated statements. | Move Rich to a demo extra. Keep Pydantic and PyYAML for the primary workflow API. Prioritize bounded table lifetimes and optional tracing before splitting packages. |

## Release blockers and regression cases

**POC update.** The runner now isolates cache schemas and scopes, supports cache bypass, and cleans up temporary objects. See [run lifecycle tests](../tests/test_run_lifecycle.py) and [usage](dag-authoring.md#read-results-and-debug-a-run). The findings below describe the original baseline. Richer failure diagnostics and packaging remain planned.

Local checks used Python 3.13.4 and DuckDB 2.0.1. All 25 existing unittest cases passed. The following probes used fresh in-memory databases and public Graph and Node objects.

1. **Silent cache coercion.** Run a single cached node with SQL `SELECT * FROM $input`, fixed name and revision. Supply `SELECT 1 row_id, 2 x` then `SELECT 1 row_id, '002' x`. The second result is integer 2. The cache table keeps the first schema and insert-by-name casts the new value. Include the ordered input and bound output names and types in a versioned cache identity alongside the existing SQL and revision. Bind against empty inputs without invoking models. Scope by DAG and caller namespace by default. Require explicit revision changes for external lookups or macro changes invisible to the key. Test exact value and type, a repeat hit, and isolation across namespaces.
2. **Connection growth.** Three runs of one uncached identity node left 2, 4 and 6 temporary run tables on one connection. Track created objects per run. Drop scratch objects after last use and expose idempotent Run.close() plus context management for retained results. Clean failed runs automatically. Test 100 closed runs, a failing callback, and two simultaneous result handles on one connection. Counts must return to baseline without removing caller tables or persistent cache entries.
3. **Implicit writes and partial success.** Graph.run creates the dag schema even for SQL-only runs. Each node commits independently and routing follows commit. Create persistent objects lazily, add a cache-off option and document that earlier writes survive later failures. Test a read-only source with temporary outputs and caching disabled, plus a late failure with an attached writer. Expose run ID, node, phase and original cause on failure. Document that callers must supply a connection outside an active transaction.

## Implementation sequence

### 1. Establish an installable baseline

- Use the working import name `duckdb_dag` under src and check distribution name availability before publishing. Configure a build backend in pyproject.toml, remove package=false, refresh the lockfile and update imports and documentation links.
- Keep fixtures, support SQL, migrations, profiles and CLI outside the wheel. Run the support demo as an integration consumer. Preserve existing Python and dependency bounds initially.
- Build wheel and sdist. Install each in a clean environment outside the checkout and run a SQL-only workflow without Rich, credentials or network access at runtime.

### 2. Fix execution and cache behavior

Implement the three blockers above with failing regression tests first. Keep the POC cache separate from the new format and document cold starts. Provide explicit cache deletion scoped to an owned namespace. Document that cached stages persist full rows, potentially including sensitive inputs. Make SQL capture opt-in since statements can contain literals.

### 3. Stabilize the public API

Keep load_workflow(path, models, db=...) as a convenience wrapper. Add parsing from text or mappings and a compile step accepting a backend and optional lookup connection. Require an explicit DAG ID when no filename supplies one. Explain when to recompile after rubric changes. Keep low-level cache and routing internals private.

Proposed usage after implementation, assuming the host has staged the source tables and the workflow uses SQL only.

```python
from duckdb_dag import load_workflow

workflow = load_workflow(path)
with workflow.run(db, cache=False) as run:
    rows = run.output("summary").fetchall()
```

Resolve output names against workflow.outputs and return a DuckDB relation valid until cleanup. Preserve access to intermediate tables for debugging. Document row identity, null routing, fan-in conflicts, reserved columns and the backend mapping from structured_output to record. Treat workflow SQL as executable code. YAML validation provides no SQL isolation.

### 4. Qualify and publish a preview

- Test Python 3.11 through the newest interpreter supported by the dependency set on Linux, macOS and Windows. Exercise minimum and latest allowed DuckDB on Linux. Narrow advertised combinations if installation or behavior differs.
- Benchmark cold, warm and disabled caches with 1,000 and 100,000 synthetic rows, narrow and wide inputs, linear and fan-out graphs. Record wall time, peak process memory, database growth and remaining temporary objects. Compare against the POC on identical hardware. Use these measurements to decide whether to replace edge copies with views.
- Run offline fixtures from the installed wheel and keep live provider checks opt-in. Record tested extension versions. Add a non-support example, API reference, changelog and owner-approved license before public distribution.
- Publish a release candidate to a test index, reinstall it and verify both examples. Promote the tested code to 0.1.0 once the blocker tests, artifact checks and platform matrix pass. Document API and cache compatibility expectations for pre-1.0 releases.
