# Customer history restatement

Status: accepted for the synthetic warehouse fixture.

Customer history is rebuilt from business-effective events as a bounded table.
A merge keyed only by version hash cannot remove an obsolete interval after an
effective-date correction. Rebuilding avoids overlapping or orphaned versions.
The first version retains the reserved per-customer inferred key; later versions
derive keys from customer and effective date.

This scans the customer history on each build and can require fact restatement.
The fixture contains [480,000 change rows](../evidence/m3/raw_load_receipt.json);
it does not justify an unrestricted
production-history rebuild. Product SCD1 continues to merge by natural key.
Older corrections require explicit affected-history backfill of facts. A narrow
lookback alone cannot promise to repair historical foreign keys or moved dates.

For a larger history, replace this with an atomic affected-customer replacement
strategy and retain the same interval and key controls.
