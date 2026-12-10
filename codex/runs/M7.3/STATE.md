# M7.3 state

batch: RUN_M7
current: M7.3 / fix idempotent producer config after first Kafka lab failure
attempt: 1/3
last: FAIL — Kafka semantics lab rejected `max_in_flight_requests_per_connection=5` for the idempotent producer in kafka-python 2.3.3, before creating a receipt. Saved the log to D scratch and stopped the M7 Compose stack/volumes. Updated the producer options to the supported limit of 1; 7 offline M7.3 tests, compileall, Ruff, targeted pre-commit/secret scan, and diff check pass locally. Fixture suite on the previous M7.3 head `0477a89` passed 59 tests, skipped 2 opt-in integration modules, 0 failures in 222.256 seconds. M7.2 is complete locally; GitHub push/PR/CI remain parked after the origin fetch timeout. C-R2.1 owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: commit the Kafka producer config fix, refresh the combined bundle, rerun the M7.3 fixture suite first, then retry Kafka semantics and Protobuf compatibility. Afterward run the Pub/Sub emulator lab, record sanitized receipts, and update coverage status. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; the failed M7.3 Kafka lab stack/volumes/state were removed; two approved firewall rules remain. At 15:28 ICT, cumulative use is about 5.21/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
