# M8.1 erasure and retention receipt (sanitized)

**Run date:** 2026-12-10 UTC
**Outcome:** `LOGICAL_PURGE_CONFIRMED`
**Data:** synthetic only; no raw values, profile tokens, keys, or project identifiers are included.

The final pre-write X1 inventory is recorded in [`m8_1_x1_preflight.md`](m8_1_x1_preflight.md).

## Row-count checks

| Layer | Before total | Before subject | Before control | Fixed pre-delete subject count | Current subject after | Current control after | After total |
|---|---:|---:|---:|---:|---:|---:|---:|
| Raw | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Bronze | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Staging | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| Gold | 3 | 1 | 1 | 1 | 0 | 1 | 2 |
| SCD2 snapshot | 6 | 2 | 2 | 2 | 0 | 2 | 4 |

The fixed pre-delete timestamp was `2026-12-10T05:31:44.007416Z`, after table creation. Ten exact M8 delete jobs completed (five initial deletes and five idempotent reruns); every rerun affected zero rows. Submitted, started, and ended timestamps and exact job IDs are retained in the ignored private run receipt/ledger, not this public evidence page.

## Retention and cost

- All five tables have explicit `2026-12-24T00:00:00Z` expiration and 14-day ingestion-partition TTL; metadata was read back after deletion.
- `m8_privacy` time travel is configured to 48 hours. The fixed historical counts were verified; the 48-hour expiry itself was not observed. The seven-day fail-safe is non-queryable. Timed table/partition expiry remains `PENDING` until observed.
- Cumulative M8.1+M8.2 ledger at this checkpoint: 335,544,320 billed bytes (320 MiB). On-demand query-rate estimate: USD 0.001907 at the public US-central rate of USD 6.25/TiB. This is an estimate, not an invoice; later M8.2 usage is included in the shared private ledger.

## Limitations

This receipt proves a logical row purge for a small synthetic fixture, not immediate physical erasure, complete production lineage, a real subject request, or legal completion. No external notification was sent. The initial raw CTAS attempt failed before table creation, was verified as zero billed bytes, and was safely resumed after a code correction; it is retained only in the private ledger.
