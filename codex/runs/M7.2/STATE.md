# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R2 (offset-cap comparison `m72-offset-50-r1` active)
attempt: 2/3
last: PASS — feasibility run `m72-feasible-50-r1` drained all 18,000 rows, with 15,000 samples in the 5-minute measurement window. p50/p95/p99 were 68,092/86,258/90,261 ms; measurement-window lag p95/max were 4,338/4,617 offsets. Receipt, gzip samples, and lag samples were copied into `docs/evidence/m7/`; remote/local SHA256 hashes match. The earlier 200 events/s control `m72-control-200-r3` timed out before drain and remains documented as incomplete only.
parked: none
next: poll `m72-offset-50-r1` through completion; then reset M7 Compose volumes/state and run the 3-second-trigger comparison, followed by the six-partition comparison. Select settings by p95 latency among complete runs and then measure at selected 25/50 events/s; run the 4-watermark fixture afterward. Keep GitHub push/PR/CI parked per O7.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 13:26 ICT, cumulative use is about 3.18/12 VM-hours (prior 0.13 plus current ~3.05); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
