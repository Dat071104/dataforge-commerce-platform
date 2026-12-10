# M7.2 resume state

batch: RUN_M7
current: M7.2 / B-R2 (selected-rate 25/s run ready after fixture suite)
attempt: 2/3
last: PASS — refreshed-code fixture suite at VM head `2e3df16` collected 68 tests: 66 passed, 2 skipped, 0 failed in 241.904 seconds. JUnit SHA256 `fe24eddc31ccd74e3820ae6fca76a5fdfdf6b61c2b45caec2a1bce8d1faaa046`; console log SHA256 `799f0f47f4d7bebe6a561d219bde8837dee09b26bc4b1a12f2267088b1353599`. Sanitized summary updated in `docs/evidence/m7/m7_fixture_unit_results.json`. The initial selected-25 launch had exited before Compose due to the old rate allowlist; the committed wrapper now accepts 25/s.
parked: none
next: launch `m72-selected-25-r1` at 25 events/s, max offsets 5,000, 1-second trigger, and 3 partitions. The selected-setting 50/s result is `m72-offset-50-r1`. Then run the 4-watermark fixture, produce the chart/cost ledger, run final local gates, fetch `origin/main`, and complete the PR/CI handoff.

PR: not created; base will be `main`
cloud: `m7-stream-20261210` running since 10:23 ICT; two approved firewall rules remain. At 14:29 ICT, cumulative use is about 4.23/12 VM-hours (prior 0.13 plus current ~4.10); VM budget 2/4. Recompute after teardown.
constraints: only worktree `D:\DATA_ENGINEER\DataForge_worktrees\m7`; no M5/M6 resources; no cloud writes 08:55–10:15 ICT; all temp/cache paths under `D:\DATA_ENGINEER\review_scratch\_tmp\m7`.
