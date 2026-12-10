# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R3 (four-watermark late-data fixture; Compose stack is down)
attempt: 2/3
last: PASS — selected-rate run `m72-selected-25-r1` drained all 9,000 rows, with 7,500 measurement-window samples at 25.0 events/s. At max offsets 5,000, 1-second trigger, and 3 partitions, p50/p95/p99 were 29,270/40,290/42,710 ms; lag p50/p95/max were 912/1,260/1,752. All 9,000 compressed samples match the workload count; remote/local hashes match. Selected 50/s result is `m72-offset-50-r1`.
parked: none
next: run the deterministic watermark fixture at 0, 2, 10, and 30 minutes in the Spark container. Then produce the chart/cost ledger, run final local gates, fetch `origin/main`, and complete the PR/CI handoff.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 14:43 ICT, cumulative use is about 4.47/12 VM-hours (prior 0.13 plus current ~4.34); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
