# Bounded updated-at extraction

The timestamp experiment uses a separate synthetic PostgreSQL 16 payment source.
Its `updated_at` is a lab-owned field added to a verified medium fixture; it is
not a field recovered from the original generator contract. The existing
sequence-journal route and strict-timestamp counterexample remain unchanged.

## Source and extraction contract

Each row has an immutable payment key, UTC microsecond `updated_at`, separate
UTC business date, nullable exact NUMERIC(18,2) amount, nullable status and a
boolean tombstone. A changed postimage must receive a newer source timestamp.
Equal key/timestamp with unequal payload is ambiguous and rejected, including
conflicts against already published current state. Exact duplicates collapse.
Tombstones remain in current state; consumers filter them explicitly.

Within one repeatable-read source snapshot, extraction fixes an upper timestamp
bound and pages in `(updated_at, pk)` order. Reopening a poll uses an inclusive
24-hour timestamp lookback from the committed cursor, including lower keys at
the cursor timestamp. A strict tuple seek alone is insufficient between polls.
The source writer must ensure delayed commits remain in this reopened band at
the next successful poll. Long outages can violate that assumption.

Transport uses typed Parquet, immutable manifests and create-only object names.
The `dt=` path denotes extraction day, not the business partition date. Durable
watermarks must follow verified publication. Resume must reconcile original
object generations, load/publication job identities and checkpoint state before
submitting more work; equal output counts alone do not establish replay safety.

## Guarantees and limitations

| Case | Bounded timestamp path | Existing serialized change journal |
|---|---|---|
| Equal timestamps on different keys | Composite pagination plus inclusive reopen | Distinct sequence positions |
| Lower-key late tie inside the band | Selected again and merged by key/version | Selected by later committed sequence |
| Repeated updates to one key | Latest visible timestamp postimage; intermediate states may disappear | Each journal event remains observable |
| Conflicting equal key/timestamp | Fail closed; no inferred recency | Sequence orders explicitly distinct events |
| Delayed commit within the band | Selected on a later successful poll | Committed journal sequence remains available |
| Stale timestamp outside the band | Can be missed; explicit reconciliation required | Later sequence can expose old business timestamps |
| Tombstone | Supported when source retains a timestamped postimage | Explicit delete event |
| Invisible hard delete | Cannot be detected by timestamp polling | Supported only if deletion emits a journal event |
| Source history | Current postimages, bounded lateness assumption | Retained journal plus serialized allocation/commit contract |
| Work per poll | Re-read the band, deduplicate and compare | Read events beyond committed sequence |
| Cost | Depends on window density, poll cadence and source index | Depends on change volume and journal retention |

The [live receipt](../evidence/m4/updated_at_receipt.json) records three
PG16-to-Parquet-to-GCS-to-BigQuery polls on 74,040 unique payment postimages,
including a two-row update/tombstone transaction and unchanged replay. Original
CSV projections independently control the full before/after value hashes.
Injected failures after upload, after load and after publish-before-checkpoint
resume original transport generations and warehouse jobs. The independent
PostgreSQL transaction probe records delayed-commit snapshot visibility and
the deliberately negative stale-timestamp and physical-delete controls.

The recorded run is a bounded lab proof. Cost estimates and broader backfill
concurrency guarantees require their own evidence.
The timestamp route is not equivalent to CDC. The original strict-timestamp
test is a negative control, not evidence of completeness of the new route.
