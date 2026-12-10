# M7.3 state

batch: RUN_M7
current: M7.3 / commit and ship PublisherClient cleanup fix; rerun fixtures first
attempt: 1/3
last: FAIL - Pub/Sub retry 2 wrote no receipt. The scenario loop reached cleanup, then the stale VM head `6ca84fe` called unsupported `PublisherClient.close()`; the local removal was uncommitted and absent from the bundle. The emulator was torn down. The local fix passes 8 offline tests, compileall, Ruff, and targeted pre-commit; the log is saved in D scratch.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: commit the local close-call removal, build/verify/transfer a fresh bundle, checkout the new M7.3 head, and rerun the fixture suite. If green, retry the isolated Pub/Sub emulator once more; then update coverage, final gates, and teardown proof.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; Week 8 stack and Pub/Sub emulator are down; two approved firewall rules remain. At 16:17 ICT, cumulative use is about 6.03/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. About 2h05m remain before the 8-hour TTL; final cost and teardown proof remain pending.
