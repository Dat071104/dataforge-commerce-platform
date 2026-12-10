# M7.3 state

batch: RUN_M7
current: M7.3 / rerun fixture suite on Pub/Sub cleanup-fix head `4d818ec`
attempt: 1/3
last: PASS - removed unsupported `PublisherClient.close()` in commit `4d818ec`; local M7.3 tests, Ruff, compileall, targeted pre-commit, and diff checks passed. The prior retry used stale code and failed during cleanup; its log is in D scratch. Transferred/verified fresh bundle SHA256 `2b7300430aab06ddc7ac87026bea2f64f5fbcfdf94c458d05ea0e53495eb2915`; VM is checked out at `4d818ec` and the fixture suite is active.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: poll the fixture suite to green. Then rerun the isolated Pub/Sub emulator with the cleanup fix, verify and copy its receipt, update coverage, run final local gates, then delete the VM and firewall rules with proof. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; fixture rerun is active and two approved firewall rules remain. At 16:21 ICT, cumulative use is about 6.09/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. About 2h02m remain before TTL; final cost and teardown proof are pending.
