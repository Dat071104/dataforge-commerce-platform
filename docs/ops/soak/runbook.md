# Finite soak operations

The scheduled synthetic commerce and weather soak runs from 2026-12-10 through 2026-12-23. The VM starts at 08:15 ICT, the DAG runs at 09:00, publication is due at 10:00 and the VM is scheduled to stop at 11:15. Operators do not initiate cloud writes or BigQuery jobs from 08:55 to 10:15 ICT; the scheduled pipeline operates in its configured window. The schedule expires at 2026-12-24 00:00 UTC; expiry is not proof that the VM stopped. Soak data retention ends at 2026-12-31 00:00 UTC.

After 10:15, an authorized operator checks scheduled runs, both domains' expected and actual controls, quality results, publication time and version, missing elapsed dates, incidents, schedule and own estimated cost. Record observation time, late checks, failures and actions in the private daily log. Do not count future dates or recovery/drill runs as good scheduled days. See [SLO rules](../slo.md).

If a publication threatens protected data or integrity, preserve last good and checkpoints and notify the operator; follow the approved incident controls. Two bad elapsed scheduled days freeze discretionary changes and drills. The D7 adaptive check is advisory; shadow-to-block promotion requires ten consecutive qualifying clean runs including F-N0, no P1 false positives and reviewed per-check settings.

Two proposed drills require separate authorization, isolated targets, a last-good hash, reset, alert allowance reconciliation and human receipt evidence. At expiry, the operator must remove further starts, drain in-flight jobs and verify the stop under a separately reviewed closeout plan. A schedule expiry is not a teardown.
