# Evidence crosswalk

Revision: M9.0 candidate `d2eb90ac2655d6640974dc394521388949951379`; a source or test is a pointer, not a claim that every predicate passed. Owner review remains pending.

| ID | Requirement | Source at revision | Scope and disposition | Remaining action |
|---|---|---|---|---|
| M-1 | One coherent platform | [bus_matrix.md](../../docs/modeling/bus_matrix.md) | Source or bounded fixture; no new execution claimed | Review ERD and live lineage against architecture requirement |
| M-2 | Correct dimensional modeling | [tests_receipt.json](../../docs/evidence/m3/tests_receipt.json) | Source or bounded fixture; no new execution claimed | Review full grain and as-of controls against requirement |
| M-3 | Realistic scale | [spark_depth_receipt.json](../../docs/evidence/m6/spark_depth_receipt.json) | Source or bounded fixture; no new execution claimed | Review generator manifest and anomaly coverage against requirement |
| M-4 | Measured performance | [spark_skew_and_tuning.md](../../docs/perf/spark_skew_and_tuning.md) | Source or bounded fixture; no new execution claimed | Review Postgres and BigQuery receipts alongside Spark benchmark |
| M-5 | FinOps | [cost_design.md](../../docs/finops/cost_design.md) | Design or fixture; pending accepted final evidence | M6.3 / M8.3 owners: provide accepted results |
| M-6 | Reliability in operation | [slo.md](../../docs/ops/slo.md) | Design or fixture; pending accepted final evidence | M6.3 / M8.3 owners: provide accepted results |
| M-7 | Pipeline-handling patterns | [SYLLABUS_COVERAGE.md](../../docs/SYLLABUS_COVERAGE.md) | Source or bounded fixture; no new execution claimed | Assess all pattern rows below; missing predicates stay pending |
| M-8 | Streaming correctness | [streaming_latency.md](../../docs/perf/streaming_latency.md) | Source or bounded fixture; no new execution claimed | Review replay, DLQ and parity evidence alongside latency |
| M-9 | Governance lifecycle | [m8_1_erasure_receipt.md](../../docs/evidence/m8/m8_1_erasure_receipt.md) | Synthetic drill; timed expiry unobserved | M8/M5: supply exact-object observation receipts |
| M-10 | Engineering hygiene | [ci.yml](../../.github/workflows/ci.yml) | Source or bounded fixture; no new execution claimed | Review coverage, logging, property tests and IaC evidence |
| M-11 | Communication | [demo_script.md](../../docs/demo/demo_script.md) | Draft script; owner review and recorded video pending | Owner: review ADRs and resolve video evidence |
| P-1 | Idempotent rerun = NO_OP across the daily pipeline | [test_m5_soak_runtime.py](../../tests/test_m5_soak_runtime.py) | Source or bounded fixture; no new execution claimed | Daily pipeline identical-hash rerun receipt still needed |
| P-2 | Partition-scoped backfill with cost receipt | [backfill_receipt.json](../../docs/evidence/m4/backfill_receipt.json) | Source or bounded fixture; no new execution claimed | Review backfill scope and no-op receipt |
| P-3 | Late-arriving facts (lookback) | [test_backfill.py](../../tests/m4/test_backfill.py) | Source or bounded fixture; no new execution claimed | Review exact D-3 late-update test |
| P-4 | Late-arriving dimensions (inferred members) | [m3_customer_asof_fact_keys.sql](../../dbt/dataforge/tests/m3/m3_customer_asof_fact_keys.sql) | Source or bounded fixture; no new execution claimed | Review fact-before-dimension resolution test |
| P-5 | Duplicates / out-of-order | [test_cdc_reference.py](../../tests/property/test_cdc_reference.py) | Source or bounded fixture; no new execution claimed | Review order-independence property test |
| P-6 | Same-timestamp updates (watermark trap) | [test_change_cursor_counterexample.py](../../tests/learning/test_change_cursor_counterexample.py) | Source or bounded fixture; no new execution claimed | Review same-timestamp counterexample |
| P-7 | Schema evolution additive / breaking / rename | [t6_schema_evolution.json](../../docs/week8/evidence/t6_schema_evolution.json) | Source or bounded fixture; no new execution claimed | Review additive and breaking schema assertions |
| P-8 | Write-Audit-Publish with last-good | [test_wap.py](../../tests/week9/test_wap.py) | Source or bounded fixture; no new execution claimed | Review failed-candidate last-good test |
| P-9 | Quarantine and replay | [quarantine_demo_report.md](../../tests/week9/evidence/quarantine_demo_report.md) | Source or bounded fixture; no new execution claimed | Review quarantine release drill receipt |
| P-10 | Streaming DLQ + replay | [test_t8_m7.py](../../tests/streaming_cdc/integration/test_t8_m7.py) | Source or bounded fixture; no new execution claimed | Review poison and replay assertions in CI |
| P-11 | Effectively-once sink | [test_t1_t7.py](../../tests/streaming_cdc/integration/test_t1_t7.py) | Source or bounded fixture; no new execution claimed | Review unchanged replay assertions in CI |
| P-12 | SCD2 from CDC incl. deletes | [test_scd2_parity.py](../../tests/streaming_cdc/test_scd2_parity.py) | Source or bounded fixture; no new execution claimed | Review delete parity fixture and execution |
| P-13 | Retry classification, rate limiting, pagination | [test_http_source.py](../../tests/test_http_source.py) | Source or bounded fixture; no new execution claimed | Review 429, terminal 4xx and pagination tests |
| P-14 | Freshness SLO + error budget | [slo.md](../../docs/ops/slo.md) | Design or fixture; pending accepted final evidence | M6.3 / M8.3 owners: provide accepted results |
| P-15 | Cost guardrails | [cost_design.md](../../docs/finops/cost_design.md) | Design or fixture; pending accepted final evidence | M6.3 / M8.3 owners: provide accepted results |
| P-16 | PII lifecycle | [m8_1_erasure_receipt.md](../../docs/evidence/m8/m8_1_erasure_receipt.md) | Synthetic drill; timed expiry unobserved | M8/M5: supply exact-object observation receipts |
| P-17 | Prod vs PR data diff with tolerance | [RFC-001-weather-pipeline-reliability.md](../../docs/week9/RFC-001-weather-pipeline-reliability.md) | Source or bounded fixture; no new execution claimed | Review tolerant data-diff execution receipt |
| P-18 | Small files, compaction, time travel | [format_receipt.json](../../docs/evidence/m4/format_receipt.json) | Source or bounded fixture; no new execution claimed | Review compaction and time-travel measurements |
| P-19 | Recovery drill | [m8_2_restore_receipt.md](../../docs/evidence/m8/m8_2_restore_receipt.md) | Source or bounded fixture; no new execution claimed | Review restore timing and exact source scope |
| P-20 | Auto lineage | [m8_2_ci_fixture_lineage.md](../../docs/evidence/m8/m8_2_ci_fixture_lineage.md) | CI fixture; no live lineage claimed | Operator: provide live lineage evidence if required |
| P-21 | Concurrency guard | [test_c2_sql_shape.py](../../tests/m4/test_c2_sql_shape.py) | Source or bounded fixture; no new execution claimed | Review concurrency refusal and partition lock tests |
| P-22 | Metrics dictionary + BI reconciliation | [metric_contract.md](../../docs/metric_contract.md) | Source or bounded fixture; no new execution claimed | Power BI Desktop reconciliation remains unverified |
| P-23 | Adaptive volume anomaly | [m8_2_adaptive_volume.md](../../docs/evidence/m8/m8_2_adaptive_volume.md) | Design or fixture; pending accepted final evidence | M6.3 / M8.3 owners: provide accepted results |
| P-24 | Refactor safety | [0018-legacy-native-deprecation.md](../../docs/adr/0018-legacy-native-deprecation.md) | Source or bounded fixture; no new execution claimed | Data equality requires scratch comparison alongside manifest proof |
| P-25 | DAG integrity | [test_m5_soak_skeleton.py](../../tests/test_m5_soak_skeleton.py) | Source or bounded fixture; no new execution claimed | Review complete DAG integrity and dry-run receipts |
