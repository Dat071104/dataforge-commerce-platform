# M7.3 state

batch: RUN_M7
current: M7.3 / retry Kafka semantics on the refreshed stack
attempt: 1/3
last: PASS — fixture suite on refreshed head `841132d` collected 62 tests: 60 passed, 2 skipped, 0 failed in 210.222 seconds. JUnit SHA256 `19ad139932c204dbebba81a3c75220353ab71626ecc7e0a1339353f6a164ebe3`; console log SHA256 `86db69c41c612e982e4ac0d8d71b04e5fd4529efc91dce6c4871ef07abe70f5f`. Sanitized summary updated in `docs/evidence/m7/m73/fixture_unit_results.json`. The idempotent producer fix uses max in-flight 1; local tests/gates passed. The earlier Kafka failure log remains in D scratch. GitHub push/PR/CI remain parked after the origin fetch timeout; owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: start the healthy Week 8 stack, retry Kafka semantics, then run Protobuf compatibility against Schema Registry. Stop the stack before running the isolated Pub/Sub emulator; record sanitized receipts and update coverage. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; fixture rerun is complete, no Compose service is active, and two approved firewall rules remain. At 15:36 ICT, cumulative use is about 5.34/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
