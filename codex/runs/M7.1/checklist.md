# M7.1 checklist

- [x] A-R1.1 Pure customer SCD2 transition logic applies changes by key and source version (evidence: `codex/runs/M7.1/unit-local-pass2.log`).
- [x] A-R1.2 Each micro-batch collapses to its latest event per key and applies winners in version order (evidence: `codex/runs/M7.1/unit-local-pass2.log`).
- [x] A-R1.3 Deletes close a live version and open a deleted version; tombstones are ignored (evidence: `codex/runs/M7.1/unit-local-pass2.log`).
- [x] A-R1.4 Spark `foreachBatch` calls the shared transition logic and MERGEs into the Delta SCD2 table (evidence: Week 8 run 48259244484, Spark parity unit passed).
- [x] A-R2.1 Independent test and fixtures are copied verbatim with matching SHA-256 values (evidence: `codex/runs/M7.1/parity-sha256.txt`, commit `12398d6`).
- [x] A-R2.2 Pure adapter matches the dbt SCD2 fixture (evidence: `codex/runs/M7.1/unit-local-pass2.log`).
- [x] A-R3.1 Replaying the same change set and recorded Kafka offset ranges leaves table contents and row hashes unchanged (evidence: Week 8 run 48259244484, T9 passed).
- [x] A-R3.2 Docs use the approved effectively-once wording (evidence: `docs/week8/scd2_dlq_replay.md`).
- [x] A-R4.1 Invalid records route to DLQ and quarantine with required metadata (evidence: Week 8 run 48259244484, T10 passed).
- [x] A-R4.2 Quarantined records can be replayed idempotently after correction (evidence: Week 8 run 48259244484, T11 passed).
- [x] A-R4.3 DLQ-rate metric and 1% alert threshold are documented (evidence: `docs/week8/scd2_dlq_replay.md`).
- [x] A-R5.1 T1-T7 and T8-T11 pass in the Week 8 CI Compose lane (evidence: Week 8 run 48259244484).
- [x] A-R5.2 Design, replay, and DLQ deliverables link the successful CI evidence artifact (evidence: `docs/week8/scd2_dlq_replay.md`, `docs/week8/evidence/README.md`).
- [x] A-R5.3 Local gates pass, PR exists, and all exact-head CI runs are recorded (evidence: `unit-local-final.log`, `ci-final.json`, `ci-runs-detailed.json`, exact head `fca6c6e9f10a6f9a296b67e5a7e28018a3d43149`).

