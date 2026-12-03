# Bound incremental correction guarantees

Status: accepted for the two-year synthetic warehouse fixture.

Correction after empty-source review: validation is an unconditional scalar
SELECT fetched through the shared `m3_assert_scalar` macro before materialization.
It returns exactly one row of removed/changed/empty-partition counts, even when
the current source has no rows. A positive count raises a compiler error before
overwrite or MERGE. Fulfillment uses the same scalar mechanism for removed keys.
The macro rejects semicolons, non-SELECT/WITH prefixes and write/script keywords;
regression tests additionally parse the rendered SQL with the common sqlglot
read-only validator. Model-level hooks and SQL headers remain forbidden.
The wrapper's no-introspection compile pass renders but does not execute this
scalar query; dbt provides no per-node connection in that mode. The build/run
pass executes it while compiling each node after its dependencies are ready,
within dbt's acquired node connection and before that node's materialization.

Transaction and periodic facts recompute their full bounded source output before
an incremental overwrite. They compare canonical rows in both directions outside
the declared replacement window. Any historical difference fails the build and
requires an explicit full-history rebuild. This includes old/new date movements
and customer-history foreign-key restatements. A replacement date that becomes
empty also fails, because dynamic insert-overwrite cannot infer an empty partition
from source rows alone.

Only declared dates are emitted to insert-overwrite. The default replacement window
remains D, D-1 and D-2 against the pinned fixture evaluation date. Existing target
reads carry explicit fixture date bounds and partition-filter requirements remain on.

This costs more read/compute work than window-only input filtering. It is a bounded
correctness choice, not a claim of an efficient production CDC strategy. Measure
processed/billed bytes at execution. A later affected-key/change-ledger design can
replace full comparison when it provides equivalent correction and deletion controls.
