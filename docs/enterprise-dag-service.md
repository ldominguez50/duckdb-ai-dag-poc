# Enterprise DAG service

Teams publish versioned DAGs and request runs through a shared service. A Lambda worker runs the approved workflow in DuckDB, reading inputs from Postgres and saving results back to Postgres. Teams can change their SQL and workflow definitions through versioned releases while the worker code stays shared.

This is a proposed architecture. The repo currently demonstrates the workflow runner, offline and live model backends, and response storage in DuckDB.

## How it fits together

```mermaid
flowchart LR
    Teams[Teams and internal apps] --> API[Workflow and run API]
    Events[EventBridge] --> Intake[Run submission]
    API --> Intake
    API --> Registry[(Workflow registry)]
    Intake --> Runs[(Postgres runs and outbox)]
    Runs --> Relay[Outbox relay]
    Relay --> Queue[SQS]
    Queue --> Worker[Lambda worker with DuckDB]
    Registry --> Worker
    AppDB[(Application Postgres)] -->|Approved input rows| Worker
    Worker -->|Results and status| Runs
    Runs -->|Status and results| API
```

Use REST for explicit requests such as a manual run or a backfill. Use EventBridge when an app already emits a business event such as `TicketUpdated`. Configure the service to map that event to a registered workflow. Both paths create the same kind of run and send its ID to the same worker.

## Register, version, and run

| Endpoint | What it does |
| --- | --- |
| `POST /dags` | Register a stable DAG ID and its owning team. The request can include the first version. |
| `POST /dags/{dag_id}/versions` | Submit a new version of the workflow YAML and any SQL it uses. Validate the definition before making the version available to run. |
| `PATCH /dags/{dag_id}` | Set the active version. A team can test a version explicitly before making it the default. |
| `POST /dags/{dag_id}/runs` | Request a run with input references, such as ticket IDs, and an optional version. Return `202 Accepted` and a `run_id`. |
| `GET /runs/{run_id}` | Return the run state, the version used, and the result or error when available. |

Each published version is immutable. It identifies the YAML and SQL, accepted inputs, approved data sources, output destination, and model profile. The registry can store metadata in Postgres and point to a versioned bundle in S3. The service pins the version when it accepts a run, so changing the active version affects future submissions. Use an idempotency key for API retries or the source event ID for repeated deliveries of the same event.

## What the worker does

1. **Load the run.** The queue message carries a `run_id`. The worker claims the run and loads its pinned workflow, model profile, and input references.
2. **Stage the inputs.** DuckDB attaches to the application's Postgres database in read-only mode. The worker copies the selected rows and lookup tables into local DuckDB tables before calling models. Workflow SQL shapes those rows and supplies the unique `row_id` each DAG expects. [DuckDB Postgres extension](https://duckdb.org/docs/stable/extensions/postgres)
3. **Run the DAG.** The worker uses the existing [YAML workflow loader](../lib/workflow.py) and keeps intermediate results on the same DuckDB connection. Each workflow supplies its own transformations through its source query and SQL nodes.
4. **Save the results.** A Postgres writer stores the final results in application-friendly columns, raw node responses in `jsonb`, and the run's completion state in one service database transaction. If an app needs a copy in a separate database, publish it after the commit and make the write safe to retry.

For support, the first input tables would come from tickets, severity rubrics, and incidents. Triage assigns the queue and writes the handoff. A SQL node can then look up the newest active incident in that queue and pass it to the enrichment node. Moving that lookup from the [current demo script](../demo.py) into workflow SQL lets the shared worker run the whole support flow from a single definition.

## Keep runs reliable and teams isolated

- **Queue after the run exists.** Write the run and its outbox record in the same Postgres transaction. A relay sends the `run_id` to SQS. The worker skips completed runs and uses a time-limited claim to recover from interruptions. When saving results, it checks that it still owns the claim so an expired attempt cannot publish. [AWS transactional outbox pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) · [AWS Lambda and SQS](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html)
- **Keep current results current.** Save which input revision the run used. When publishing the latest result for a ticket, check that the ticket still has that revision so a slow run cannot overwrite enrichment for a newer edit.
- **Scope access per workflow.** Authorize publishing, running, and reading results separately. Give the worker read-only access to the workflow's approved input tables or views and write access to its output destination. Review YAML and SQL before activation because the worker executes both with its database permissions.
- **Bound the work.** Limit rows per run and concurrent runs per team. Track queue age, run duration, errors, and model usage by team and DAG. Route jobs that exhaust their retries to a dead-letter queue for investigation. Use separate worker queues or deployments when teams need different network access or concurrency limits.

## First rollout

Start with the support workflow, one API, one SQS queue, and one worker. Verify that it reads only the requested tickets, runs triage and incident enrichment, and writes both results to Postgres. Test a duplicate delivery, a ticket edited during inference, and a failed model call. Once that path works, onboard a second team by registering a different workflow and data source and running it with the same worker.

For workflow syntax and runnable YAML examples, see the [DAG authoring manual](dag-authoring.md).
