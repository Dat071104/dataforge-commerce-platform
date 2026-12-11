# Scheduled soak: first two days

Observed 2026-12-10 for D0 and 2026-12-11 for D1. D1 was checked after the scheduled window using durable warehouse records and weather execution metadata; per-task Airflow state was not inspected on D1. D0 additionally has an on-window Airflow inspection: all ten tasks succeeded on their first attempt. No manual or recovery run is counted.

| Scheduled day (ICT) | Business date | Outcome | Commerce expected / actual | Weather expected / actual | P1 / P2 | Publication UTC / deadline |
|---|---|---|---|---|---|---|
| 2026-12-10 | 2026-12-09 | GOOD | 5,472 / 5,472 | 3 / 3 | 5/5 PASS; 4/4 PASS | 02:03:36 / 03:00 |
| 2026-12-11 | 2026-12-10 | GOOD | 5,472 / 5,472 | 3 / 3 | 5/5 PASS; 4/4 PASS | 02:03:07 / 03:00 |

Both were scheduled, qualifying, successful, complete, and recorded safety and shadow PASS. The scorecard reports zero bad elapsed days, zero drills and zero late recoveries. This is 2 observed good days toward a fixed 14-day denominator, not evidence of final 13/14 attainment.

D0 publication version `vfb65382fbc3a8ed2dba7d2a1` had content hash `fb65382fbc3a8ed2dba7d2a1a9c8b5c01a4b46be7215cfee2692e628997c0e04`; its contemporaneous receipt recorded 8 consumer and 8 candidate rows with no difference. D1 current publication pointer records version `v8bfd8f51b78b75b625af373c` and hash `8bfd8f51b78b75b625af373c7bfc3ca2bed95a05a3c33702aeedd5b18bd6051c`. The D1 weather execution completed successfully, one task succeeded, at 02:02:05 UTC.

The run metadata reports 262,144,000 billed bytes and USD 0.00149 estimated query cost for each day. The materialized D1 scorecard reports 230,686,720 bytes and USD 0.001311 instead; this discrepancy is not reconciled, so neither is presented as a complete billed-job ledger. Estimated query cost excludes VM, disk, network, storage and other services.

At the late 2026-12-11 check, the three soak alert policies were enabled and no project incidents were open. This does not establish notification delivery; no human receipt is claimed. A task-level D1 inspection can be made in a later scheduled VM window and must be labelled late.
