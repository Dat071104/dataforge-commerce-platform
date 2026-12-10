# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R2 (rerun fixture suite after VM bundle refresh; benchmark is paused)
attempt: 2/3
last: PASS — six-partition sweep `m72-partition-50-r1` drained all 18,000 rows, with 15,000 measurement-window samples. At 1,000 offsets and a 1-second trigger, p50/p95/p99 were 87,238/104,486/108,986 ms; lag p50/p95/max were 4,006/5,211/5,511. Actual topic partition count was six; remote/local SHA256 hashes match. Six partitions were worse than the 3-partition baseline; max offsets 5,000/1-second/3 partitions remains the best completed candidate. The first selected-25 launch was rejected by the wrapper's supported-rate allowlist before stack startup; no workload or Compose stack ran.
parked: none
next: poll fixture suite job `/tmp/m7-fixture-20261210-m72-25s-retry.log`; if green, relaunch 25/s at max offsets 5,000, 1-second trigger, and 3 partitions. The selected-setting 50/s result is `m72-offset-50-r1`. Then run the 4-watermark fixture, produce the chart/cost ledger, run final local gates, and commit. Keep GitHub push/PR/CI parked per O7.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 14:22 ICT, cumulative use is about 4.12/12 VM-hours (prior 0.13 plus current ~3.99); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
