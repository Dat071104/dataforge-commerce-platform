# ADR 0013: Recover scale measurements with separate baselines

Status: accepted.

The first ephemeral VM had a hard cutoff before all five states could finish. The owner approved one replacement only after the first VM was removed. The verified dataset archive and exact source bundle were transferred; no data was regenerated. VM1 completed V0–V2. VM2 reran V0 and completed V3/V4. Every result hash is checked against V0 on the same VM, and every speedup uses that VM's own baseline. Samples from the two instances are never pooled: identical machine shapes do not guarantee identical timings.

The successful original load was retained when only the first container's shared-memory capacity changed. Reuse required exact counts for all 18 raw tables to match both manifest and original load receipt. A redundant validation retry was cancelled before database work. The earlier failed mart/check transaction rolled back, and marts/checks were rerun. Recreating and fully reloading the original database would have consumed the remaining measurement window without changing its proven source data.

Legacy q10 filters January 2022 and returns zero rows on the 2024–2025 profile. Its timings are recorded but support no speedup claim. A supplementary November 2024 query includes the 11/11 peak, requires nonempty output, and runs in every state on VM2 with its own V0. This preserves the read-only legacy analysis SQL while testing a relevant date window.

The partitioned copy retains the three secondary access paths plus an ID-leading composite primary key `(order_item_id, order_date_key)`. PostgreSQL requires the partition key in a partitioned uniqueness constraint. This is weaker than global uniqueness of `order_item_id`; the runner therefore separately checks `count(DISTINCT order_item_id) = count(*)` on the copy before swapping. Row counts and sales totals must also agree before and after the swap. V0 and V4 index/constraint inventories make the difference reviewable.

Raw plans are retained. Reports distinguish planned partitions from those with `Actual Loops > 0`, sum removed subplans over the whole plan tree, and preserve unfinished states as incomplete. Completed-query and state checkpoints are written atomically. Alternatives were pooling instances, publishing incomplete medians, or treating an empty predicate as optimization evidence; none supports a valid comparison.

Both databases, instances, disks and temporary firewall rules were removed. Cost is a list-price estimate until the owner checks billing. The verified source files remain local for the next phase.