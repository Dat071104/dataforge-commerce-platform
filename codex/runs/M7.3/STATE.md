# M7.3 state

batch: RUN_M7
current: M7.3 / Pub/Sub DLQ polling fix validated locally; emulator stack is down
attempt: 1/3
last: PASS — Kafka semantics and Protobuf receipts are captured, with C-R1 and C-R3 checklist rows checked. First Pub/Sub emulator attempt failed to forward the poison message within 45 seconds; each DLQ pull could block 10 seconds. The runner stopped the emulator and its log is saved in D scratch. Shortened DLQ polling to 1 second and extended the bounded window to 90 seconds; 8 M7.3 offline tests, compileall, Ruff, and targeted pre-commit pass locally. GitHub push/PR/CI remain parked after the origin fetch timeout; owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: commit the Pub/Sub timeout fix and result notes, refresh the bundle, rerun the fixture suite, then retry the isolated Pub/Sub emulator. Record the sanitized receipt and update W8 coverage status; run final local gates, then delete the M7 VM and both firewall rules with verification. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; Week 8 stack and Pub/Sub emulator are down; two approved firewall rules remain. At 15:54 ICT, cumulative use is about 5.64/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance remains within its 8-hour TTL; final cost and teardown proof remain pending.
