# Bound incremental correction guarantees

Status: accepted for the two-year synthetic warehouse fixture.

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
