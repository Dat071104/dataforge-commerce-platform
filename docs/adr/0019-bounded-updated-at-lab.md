# Isolate the bounded updated-at experiment

Status: accepted for the synthetic incremental lab.

Use a new PostgreSQL 16 database and lab-owned timestamp field on verified
medium payment postimages. Use a repeatable-read snapshot, stable upper bound,
composite keyset pagination and an inclusive 24-hour timestamp reopen. Preserve
the original sequence journal unchanged. The two cursors are not interchangeable.

Alternative: use only `updated_at > cursor`, or resume between polls with a
strict tuple seek. Both can omit lower-key late ties. The chosen lookback adds
read work proportional to window density and only handles a declared lateness
bound. Stale timestamps, long outages and unobserved physical deletes still
require reconciliation. Keep timestamped tombstones; reject ambiguous equal
versions instead of deriving recency from an unrelated sequence.

Transport uses typed Parquet, a content-bound manifest and create-only object
generations. All warehouse writes target separately recorded M4 objects with
fixed expiration. A manifest/batch derives deterministic load and publication
job IDs. Recovery inspects those original jobs and revalidates exact typed
current-state controls before writing a checkpoint. A failed client is not
evidence that its warehouse job failed or was canceled.

BigQuery NUMERIC values can return with scale nine. At the adapter boundary,
require equality to the value quantized to cents before restoring the declared
source scale; never round away fractional cents to make controls pass.

This choice avoids changing accepted generator contracts and retained outputs.
It preserves source types and makes bounded assumptions explicit. It does not
provide a general CDC service or a process-external concurrency protocol; the
separate backfill design must prove its own writer fencing and job recovery.
