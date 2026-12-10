# M7.2 resume state

batch: RUN_M7
current: M7.2 / Step 1 / substep 1.1 (finish VM Python setup and start measured control run)
attempt: 1/3
last: PASS — VM Docker/Compose is installed; IAP SSH works with an expiring instance-scoped key and project SSH metadata remains unchanged. M7 fixture/unit suite: 63 passed, 2 opt-in integration modules skipped, 0 failed in 210.24s (`docs/evidence/m7/m7_fixture_unit_results.json`). Initial control-run launch did not start a stack: the VM has no `python` alias yet. Added Python/venv host setup; refresh the bundle on VM before launching the run.
parked: none
next: refresh the verified code bundle on VM, install host requirements into the VM venv, then run control/tuning/rate and deterministic watermark sweeps; keep VM under TTL/budget. GitHub push/PR remains parked per O7 until owner restores connectivity/auth.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain; cumulative use about 0.93/12 VM-hours; VM budget 2/4.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
