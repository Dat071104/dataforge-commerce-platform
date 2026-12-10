# M7.3 checklist

- [x] C-R1.1 Kafka keyed partition ordering script and receipt (`docs/evidence/m7/m73/kafka_semantics.json`).
- [x] C-R1.2 Consumer join/leave rebalance shows assignment changes.
- [x] C-R1.3 Auto-commit loss window and manual-commit duplicate window captured.
- [x] C-R1.4 Idempotent producer transaction; aborted record only visible to `read_uncommitted`.
- [x] C-R2.1 `laptop-receipt` command enforces 6,144 MiB free RAM, starts Week 8, runs T1 plus one lab, writes receipt, and tears down (evidence: `tests/streaming_cdc/test_m73_labs.py`, offline contract test).
- [ ] C-R2.2 Owner laptop run receipt exists, or W8-01 stays PARTIAL with reason.
- [x] C-R3.1 Protobuf subject is BACKWARD; compatible schema succeeds and incompatible schema returns HTTP 409; requests/responses saved in `docs/evidence/m7/m73/protobuf_compatibility.json`.
- [x] C-R4.1 Pub/Sub emulator demonstrates ordering keys, ack deadline/redelivery, and a dead-letter topic (`docs/evidence/m7/m73/pubsub_emulator.json`).
- [ ] C-R4.2 The Kafka-to-emulator mapping table is documented. Checking it against sheet-07 P1-P4 remains pending because that workbook is unavailable in the repo/M_PLAN.
- [x] C-R5.1 Evidence links resolve; W8-02 is MET with Avro/Debezium CI and Protobuf emulator receipts. W8-01 remains PARTIAL because the owner laptop receipt is pending; VM receipts are labeled as substitute evidence.
- [ ] C-R6.1 PR/exact-head CI and handoff are parked on GitHub network recovery; controller review, phase report, and STATUS are orchestrator-owned.
