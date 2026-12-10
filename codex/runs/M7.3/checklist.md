# M7.3 checklist

- [x] C-R1.1 Kafka keyed partition ordering script and receipt (`docs/evidence/m7/m73/kafka_semantics.json`).
- [x] C-R1.2 Consumer join/leave rebalance shows assignment changes.
- [x] C-R1.3 Auto-commit loss window and manual-commit duplicate window captured.
- [x] C-R1.4 Idempotent producer transaction; aborted record only visible to `read_uncommitted`.
- [x] C-R2.1 `laptop-receipt` command enforces 6,144 MiB free RAM, starts Week 8, runs T1 plus one lab, writes receipt, and tears down (evidence: `tests/streaming_cdc/test_m73_labs.py`, offline contract test).
- [ ] C-R2.2 Owner laptop run receipt exists, or W8-01 stays PARTIAL with reason.
- [x] C-R3.1 Protobuf subject is BACKWARD; compatible schema succeeds and incompatible schema returns HTTP 409; requests/responses saved in `docs/evidence/m7/m73/protobuf_compatibility.json`.
- [ ] C-R4.1 Pub/Sub emulator demonstrates ordering keys, ack deadline/redelivery, and a dead-letter topic.
- [ ] C-R4.2 Kafka to Pub/Sub emulator mapping table covers sheet-07 P1-P4.
- [ ] C-R5.1 Coverage links resolve; W8 rows only become MET when evidence exists.
- [ ] C-R6.1 CI, PR to main, report and handoff complete; controller remains orchestrator-owned.
