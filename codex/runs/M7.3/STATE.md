# M7.3 state

batch: RUN_M7
current: M7.3 / retry Pub/Sub emulator after fixture suite passed
attempt: 1/3
last: PASS - fixture suite on Pub/Sub timeout-fix head `6ca84fe` collected 63 tests: 61 passed, 2 skipped, 0 failed in 210.886 seconds. JUnit SHA256 `9375e2d548fcb19b4779818266bc17d857dd96e148356a385f3b1a9e4c3e275d`; console log SHA256 `b3dfbe9b5229560e03ca5a90c83083f76490804ac8a491535c56a859629819b0`. Sanitized summary updated. Kafka and Protobuf receipts are complete; GitHub operations remain parked after the origin fetch timeout; owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: retry the isolated Pub/Sub emulator on the fixture-verified head. If it passes, record the sanitized receipt, update W8 coverage, run final local gates, and delete the M7 VM and both firewall rules with verification. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; Week 8 stack and Pub/Sub emulator are down; two approved firewall rules remain. At 16:04 ICT, cumulative use is about 5.82/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
