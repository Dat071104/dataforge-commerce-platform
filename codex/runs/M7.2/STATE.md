# M7.2 resume state

batch: RUN_M7
current: M7.2 / Step 1 / substep 1.1 (commit and ship startup fix, then rerun control)
attempt: 1/3
last: PASS — VM Docker/Compose is installed; IAP SSH and project-key hash are verified. Fixture suite passed (63 passed, 2 opt-in skips, 0 failed). Control attempt 3 failed before workload: cold Docker pulls (including the pinned Kafka base image) exceeded the default 180s Compose wait; cleanup removed the partial stack and no workload rows/receipt exist. Startup fixes now pre-pull/build images and allow a bounded 600s component wait under the 900s total budget.
parked: none
next: commit the startup fix, refresh the bundle/VM checkout, install the fresh host venv, rerun fixture gate, then start a new control. O7 GitHub push/PR remains parked.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain; cumulative use about 1.46/12 VM-hours; VM budget 2/4.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
