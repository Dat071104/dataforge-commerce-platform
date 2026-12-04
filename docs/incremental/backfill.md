# Bounded, resumable partition backfill

`dataforge backfill` plans inclusive UTC business dates from an immutable,
verified medium payment snapshot. The default is local-only dry-run. Source
timestamp lookback and business-partition lookback are separate clocks.

```powershell
dataforge backfill --from 2024-01-01 --to 2024-01-30 --source <verified-snapshot.parquet> --dry-run
```

The plan enumerates every date, including zero-source candidates, and records
source byte/value hashes, expected partition counts/hashes, exact destination,
lock identity and replacement policy. A maximum of 366 inclusive dates is
accepted within the verified 2024–2025 fixture. Estimated local source bytes
are identified separately from actual warehouse processed/billed bytes.

Live execution additionally requires `--execute`, `--provenance` and `--receipt`.
This isolated adapter accepts only the exact M4 payment target and separately
recorded new M4 source identities in the approved dataset. It requires private
creation records from the lab; it is not a generic arbitrary-destination SQL
runner. Creation collisions, changed original expiration or an unregistered
snapshot fail closed. Existing M3 outputs and legacy dbt targets are read-only.

## Publication and recovery

The managed date footprint is recorded separately from the larger source
coverage. Before acquiring the lease, validate the full source-derived candidate
over that footprint plus selected dates: known changes or deletions in managed
dates outside the selection require explicit backfill and fail closed. A fresh
30-day bootstrap does not implicitly manage all two years of source data.

After acquiring the fence and reconciling previous work, repeat the complete
footprint/candidate/date-move/empty validation using freshly read target,
source and completed checkpoints. Early preflight is not ownership validation:
a legitimate preceding writer can commit before this client acquires its lease.
Pending selected dates remain separate receipt intent. Published dates and
verified data-partition NO_OP dates record completion under the fence; local
completed-footprint metadata is updated only after that durable checkpoint.
The fix-2 regression is supplemented by a minimal real warehouse recheck on
separate fix2 identities after reauthentication: preceding A commits a managed
January7 correction after B preflights but before B acquires; B's in-fence fresh
validation refuses, with exactly unchanged target/checkpoints after A. A valid
corrected January8 publication and two-date NO_OP then verify completed footprint
handling. The earlier thirty-day run remains labeled fix1 historical evidence.

Each declared partition publishes in a warehouse transaction. The transaction
checks the current owner/fence, source count, unique keys and bidirectional
typed value equality, then records the partition checkpoint atomically with
the replacement. Source, code and schema identities bind the run identifier.
The transaction also compares its complete typed stage values with bound frozen
row values from the verified plan before mutation and checkpoint commit.
Equal-count payload drift rolls back. Global target key uniqueness is asserted.
The controller validates the full duplicate-sensitive typed partition hash
after publication. Untouched partition controls are compared before/after.

A durable external singleton contains owner, monotonic fence, lease and active
job intent. Default leases last 600 seconds. The isolated interrupted-job case
uses a separately recorded 120-second lease; it never shortens an existing
lease. A competing process is refused before data mutation. Every publication
transaction writes the same lock row, so takeover conflicts cannot silently
permit two owners to commit.

Persist job intent before submission. A client crash does not imply that the
server job stopped. After lease expiry, a successor reconciles the original
active job before ownership transfer or resubmission. A transaction accepted
while ownership is valid can finish on the server after its client disconnects;
the protocol does not claim instantaneous remote cancellation. New publication
submissions require a valid lease, and an old owner cannot publish under a
successor's fence. A failed server job remains a fail-closed investigation item,
rather than an unchecked blind retry.

The demonstrated thirty-day interval is January 1–30, 2024. The first client
stops after five partitions. Recovery preserves those five as checked NO_OP
and completes the other dates. An unchanged rerun reports NO_OP for all thirty
without new partition replacement jobs. Partial completion does not record
overall completion; completed partition checkpoints remain independently usable.

## Late, empty and moved-date policy

The named four-date policy is **D, D−1, D−2, D−3**, inclusive. The three-date
selection excludes D−3. When the full source reveals that correction in an
already managed D−3 date, execution rejects the request before the lease rather
than silently preserving stale data. The live correction case changes D−2 and D−3
payments, then compares the four-date result to full recomputation of the
bounded target. Older business-date corrections require explicit backfill.
This does not widen the separate 24-hour source-timestamp polling guarantee.

Unconditional source validation precedes output loops. Completely empty current
input against a populated target fails before acquiring the writer lease or
mutating data. A populated replacement date cannot silently become empty;
unexplained deletion requires an explicit rebuild decision. A known key moving
business dates currently fails the whole plan before lease acquisition,
including a two-sided backward move. Linked-date atomic rebuild is not
implemented in this bounded adapter. This prevents partial duplicate publication
when an emptied old date sorts after the new date. The pure candidate validator
retains its broader two-sided contract; it does not certify runtime support.
Earlier two-sided movement receipts are historical and superseded by fix-1.

The [receipt](../evidence/m4/backfill_receipt.json) separates independent pure
cases from actual warehouse mutations, records source/version boundaries,
partition recovery/NO_OP, concurrency and negative controls. All query clients
cap each query at 50 GiB; measured usage is scoped to labeled batch jobs and
reported as an estimate, not the shared-project invoice.
