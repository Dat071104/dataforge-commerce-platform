# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R2 (partition sweep `m72-partition-50-r1` active)
attempt: 2/3
last: PASS — 50 events/s trigger sweep `m72-trigger-50-r1` drained all 18,000 rows, with 15,000 measurement-window samples. At 1,000 offsets and a 3-second trigger, p50/p95/p99 were 112,509/128,323/131,656 ms; lag p50/p95/max were 5,037/6,542/6,815. Remote/local SHA256 hashes match. This is worse than the 1-second baseline; the 5,000-offset/1-second setting remains the best completed candidate.
parked: none
next: poll `m72-partition-50-r1` through completion. Select the best complete setting by p95 latency with bounded lag, then measure at selected 25/50 events/s; run the 4-watermark fixture afterward. Keep GitHub push/PR/CI parked per O7.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 13:58 ICT, cumulative use is about 3.71/12 VM-hours (prior 0.13 plus current ~3.58); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
