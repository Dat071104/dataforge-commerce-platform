# M8.2 CI fixture lineage evidence

**Scope:** synthetic CI fixture only. This is not live-soak lineage evidence.

The implementation keeps the existing daily DAG and task IDs. An explicit CI-only boundary writes deterministic synthetic commerce/weather rows to a local Postgres schema, builds local candidate/mart tables, records fixture metadata, and emits no real notification. A custom OpenLineage extractor supplies the reviewed table edges under `urn:dataforge:m8:ci_fixture`.

Offline tests cover the fixture-mode guard, complete task-ID map, non-empty expected edges, event DAG/task/run ID consistency, START/COMPLETE coverage, event sanitization, and the requirement that the adaptive live check waits until D7. Latest focused M8.2 suite: 21 passed.

The GitHub workflow builds a separate Airflow 3.4.0 / Python 3.11 lineage image, runs `pip check` and import/runtime assertions, executes the DAG with local Postgres, posts sanitized file-transport events to the pinned Marquez service, verifies the graph, and captures the real Marquez UI with a **CI_FIXTURE lineage** label. The workflow has `contents: read` only and does not configure cloud credentials.

The pull-request workflow at commit `140dff5` completed successfully. It verified 21 events, ten task IDs, and 18 expected input/output edges, then posted the sanitized events to Marquez. The task events contain START and COMPLETE with matching run IDs; the DAG emitted COMPLETE in `dags test`. The captured UI shows the fixture graph, not live-soak lineage.

- [Marquez UI capture](marquez-ci-fixture-lineage.png)
- [Sanitized OpenLineage events](openlineage-ci-fixture.sanitized.jsonl)
- [Verification summary](lineage-verification.json)

The committed event export additionally replaces producer and schema URLs with redacted URNs; IDs, event types, timestamps and dataset edges are preserved. Marquez received the original sanitized CI artifact before that additional redaction.
