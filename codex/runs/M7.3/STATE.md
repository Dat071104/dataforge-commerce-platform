# M7.3 state

batch: RUN_M7
current: M7.3 / host venv bootstrap and runbook update validated locally; M7.2 owns the active VM workload
attempt: 1/3
last: PASS — `requirements-integration.txt` already includes `google-cloud-pubsub>=2.44,<3`; added the missing host venv bootstrap and its runbook invocation. Current smoke: 6 M7.3 offline tests passed, compileall, Ruff, Git Bash syntax, targeted pre-commit, and `git diff --check` passed. C-R2.1 command contract is verified; owner laptop run and live emulator receipts remain pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: commit the validated host bootstrap locally. Finish M7.2 measurements first; then transfer the M7.3 head by bundle, run its fixture suite and live Kafka/Schema Registry/Pub/Sub-emulator labs on the same VM within TTL, and record receipts. GitHub push/PR/CI remain parked per O7.

PR: not created; base `main`
cloud: `m7-stream-20261210` is running M7.2 workloads since 10:23 ICT; two approved M7 firewall rules remain. At 13:36 ICT, cumulative M7 use is about 3.35/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. No M7.3 VM action until M7.2 measurements finish.
