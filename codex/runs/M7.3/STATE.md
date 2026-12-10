# M7.3 state

batch: RUN_M7
current: M7.3 / rerun fixture suite after Kafka producer fix
attempt: 1/3
last: PASS — fixed the idempotent producer setting to `max_in_flight_requests_per_connection=1` in commit `841132d`; added an offline config test (7 M7.3 tests pass with Ruff/compileall/pre-commit). Transferred combined bundle SHA256 `55a835b07488f9b1811a718f0447eabb8c6aba6d80184568e1dba2b185259fed` and checked out VM head `841132d`; fixture suite rerun is active before any lab retry. The prior Kafka attempt failed before receipt and its log is saved under D scratch. GitHub push/PR/CI remain parked after the origin fetch timeout. C-R2.1 owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: poll the fixture suite for green completion. Then retry Kafka semantics and Protobuf compatibility, stop the stack, and run the Pub/Sub emulator lab. Record sanitized receipts and update coverage status. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; fixture rerun is active and two approved firewall rules remain. At 15:31 ICT, cumulative use is about 5.26/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
