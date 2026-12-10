# M7.2 resume state

batch: RUN_M7
current: M7.2 / Step 1 / substep 1.1 (commit and ship startup fix, then rerun control)
attempt: 1/3
last: PASS — VM Docker/Compose is installed; IAP SSH and project-key hash are verified. Fixture suite passed (63 passed, 2 opt-in skips, 0 failed). Control launch hit the default 180s startup budget with 113s remaining; Compose removed the partial stack and no workload or receipt exists. Host venv lacked pip after being created before python3-venv installation; a fresh versioned venv and 900s startup budget are now prepared locally.
parked: none
next: commit startup fixes, refresh the VM bundle, install host requirements in a fresh versioned venv, rerun fixture gate if code changed, then start a new control run. GitHub push/PR remains parked per O7.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain; cumulative use about 1.46/12 VM-hours; VM budget 2/4.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
