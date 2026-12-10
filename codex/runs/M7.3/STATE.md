# M7.3 state

batch: RUN_M7
current: M7.3 / transfer branch bundle and prepare the active VM for M7.3
attempt: 1/3
last: PASS — M7.3 local head `7ea6c34` includes host venv bootstrap `bc26583` and fixture-suite runner `f9d00c9`; `requirements-integration.txt` includes `google-cloud-pubsub>=2.44,<3`. Six offline tests and local gates pass. M7.2 measurements/report are complete at local head `1f27a7d`; the selected rates were 25 and 50 events/s and the four-watermark fixture passed. A GitHub fetch to `origin/main` failed on port 443, so push/PR/CI are parked per O7. C-R2.1 command contract is verified; owner laptop receipt remains pending.
parked: OWNER_ITEM C-R2 laptop receipt remains pending the owner's laptop run.
next: build and transfer a combined bundle with M7.2 `1f27a7d` and M7.3 `7ea6c34`; reset only M7 Compose volumes/state; checkout M7.3, install host requirements, and run its fixture suite first. Then run Kafka semantics, Protobuf compatibility, and Pub/Sub emulator labs on the same VM and record sanitized receipts. Retry GitHub only after network recovery.

PR: not created; base `main`
cloud: `m7-stream-20261210` has been running since 10:23 ICT; M7.2 Compose stack is down and two approved M7 firewall rules remain. At 15:07 ICT, cumulative use is about 4.87/12 VM-hours including the prior idle VM's 0.13; budget 2/4 VMs. The instance is retained for M7.3 within its 8-hour TTL; final cost and teardown proof remain pending.
