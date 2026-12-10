# M7.3 state

batch: RUN_M7
current: M7.3 / stop Week 8 stack and run isolated Pub/Sub emulator lab
attempt: 1/3
last: PASS — Kafka semantics retry proved key ordering, join/leave rebalance, auto-commit loss window, manual-commit duplicate window, and aborted transaction visibility only under `read_uncommitted`; receipt run ID `1ccad2e0a3f2`, SHA256 `50098b8bbcbb4d0523b94101a362e829ef8e508748965d1eb061f4d1a7e6a0b0`. Protobuf lab passed BACKWARD compatibility, accepted the optional field, and rejected the incompatible field type with HTTP 409; receipt SHA256 `ea6a26c8345f24b980ae88de66133fb7bc904a407cc48b96e29f2a212df9f5ee`. GitHub push/PR/CI remain parked after the origin fetch timeout; owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: stop the Week 8 stack and run the isolated Pub/Sub emulator. Record sanitized receipt and update coverage status; run final local gates, then delete the M7 VM and both firewall rules with verification. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; Week 8 stack is active after Kafka/Protobuf labs; two approved firewall rules remain. At 15:46 ICT, cumulative use is about 5.52/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
