# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R2 (trigger sweep at 50 events/s; stack is down)
attempt: 2/3
last: PASS — 50 events/s offset comparison `m72-offset-50-r1` drained all 18,000 rows, with 15,000 samples in the measurement window. At max offsets 5,000, p50/p95/p99 were 33,311/47,863/52,363 ms; lag p50/p95/max were 2,050/3,000/3,475. Remote/local SHA256 hashes match for receipt and samples. This improves on the 1,000-offset feasibility baseline; the 200 events/s control remains incomplete after its drain timeout.
parked: none
next: reset M7 Compose volumes/state, then run the 3-second-trigger comparison at 50 events/s and 1,000 offsets, followed by the six-partition comparison at 50 events/s, 1,000 offsets, and 1-second trigger. Select settings by p95 latency among complete runs and then measure at selected 25/50 events/s; run the 4-watermark fixture afterward. Keep GitHub push/PR/CI parked per O7.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 13:39 ICT, cumulative use is about 3.41/12 VM-hours (prior 0.13 plus current ~3.28); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
