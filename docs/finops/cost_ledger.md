# DataForge cost ledger

Currency: USD. This ledger records estimated direct cloud usage for M-plan work, not invoice-settled charges. M0 used read-only listings/plans only.

## Related ledger

Historical Week 9 costs and estimates are tracked in the [Week 9 cost ledger](../week9/cost_ledger.md).

## M-plan entries

| Date (ICT) | Phase | Activity | Estimated direct cost | Metered usage | Evidence |
|---|---|---|---:|---|---|
| 2026-12-01 | M0.1 | Local dependency setup, runtime capture, pre-commit, pytest; no cloud writes. | $0.00 | No cloud query or resource usage. | [PR #59](https://github.com/Dat071104/dataforge-commerce-platform/pull/59) |
| 2026-12-01 | M0.2 | GCP metadata listings and read-only Terraform plans; no BigQuery query and no apply. | $0.00 | 0 bytes billed for BigQuery queries (none ran); invoice not queried. | [GCP preflight](../evidence/m0/preflight.md), [Terraform summary](../evidence/m0/terraform_summary.md) |

The M0.2 forecast is separate from actual use: see [cost design](cost_design.md). No hard cap is set by D1; the Week 7 budget alert is a safety net, not a spending cap.

## M2 scale run estimate

Two TTL-bounded instances were deleted after receipts were rescued. Both used n2-standard-8 and a 200 GiB SSD in us-central1; their external IPv4 addresses existed only during their lifetimes. No bill was queried.

| Run | Hours | VM USD | SSD USD | IPv4 USD | Estimate USD |
|---|---:|---:|---:|---:|---:|
| VM1 | 11.6067 | 4.5089 | 0.5406 | 0.0580 | 5.1075 |
| VM2 | 2.0325 | 0.7896 | 0.0947 | 0.0102 | 0.8944 |

Estimated subtotal: **$6.00 USD**, excluding network transfer, taxes, discounts and credits. This is an estimate, not actual billed cost. The owner verifies the invoice. [Timestamped calculation](../evidence/m2/cloud_cost_estimate.json).

Rates checked 2026-12-02: [n2-standard-8](https://cloud.google.com/products/compute/pricing/general-purpose?hl=en) $0.388472/hour; [SSD](https://cloud.google.com/compute/disks-image-pricing) $0.000232877/GiB-hour; [external IPv4](https://cloud.google.com/vpc/network-pricing) $0.005/hour. The design limits cost with hard DELETE TTL, immediate teardown, and retaining the verified dataset locally. VM2 recovered incomplete measurements; its samples were not pooled with VM1.


## M3 warehouse batch estimate and retention forecast

[Measured usage and calculation](../evidence/m3/cost_estimate.json) records the query cutoff,
SCRIPT-parent exclusion, dated official rates and component formulas. Gross on-demand
analysis is **$2.9378 estimate** before free tier, credits, discounts and tax. Remaining
BigQuery storage at the current footprint is **$0.5553 forecast**; remaining Cloud Storage
live plus seven-day soft-delete scenario is **$0.0701 forecast**; known-minimum object-insert
operations are **$0.0019 estimate**. These components sum to **$3.5650**, not an invoice or a
complete reconstructed historical bill. Missing request/retry/transfer accounting and
historical byte-hours are explicitly listed in the receipt.

[Remaining resources and scoped teardown](../evidence/m3/teardown_receipt.json) preserve
accepted raw/gold and the isolated landing bucket until their approved expirations.
No M3 VM, disk, firewall or SSH session was created. The owner-created external VM and
project SSH metadata are outside M3 and excluded from M3 costs and teardown; the project
is not claimed empty. The owner handles their separate lifecycle and invoice.

Rates checked 2026-12-03: [BigQuery pricing](https://cloud.google.com/bigquery/pricing)
and [Cloud Storage pricing](https://cloud.google.com/storage/pricing). The design bounds
work with query caps, explicit dates, absolute relation expiry, create-only landing and
exact scratch cleanup; no recurring schedule or soak is deployed.

## M4 bounded incremental, backfill and format lab (2026-12-04)

[Scoped estimate](../evidence/m4/cost_estimate.json) and [inventory](../evidence/m4/final_inventory.json) bind only recorded M4 identities. Measured query/VM/disk/IPv4 plus minimum object-create components total **USD 1.144088 estimated**, not an invoice. Query accounting excludes SCRIPT parents when counting their children: 5,934,940,160 billed bytes × $6.25/TiB. VM 2.523208 hours × $0.388472/hour; 200 GiB SSD × hours × $0.000232877/GiB-hour; IPv4 × hours × $0.005/hour. Remaining BQ storage forecast is $0.000453; GCS to the January2 cleanup deadline plus seven-day soft delete is $0.000035, separately forecast rather than incurred.

Rates checked December4 at [Compute](https://cloud.google.com/products/compute/pricing/general-purpose?hl=en), [disk](https://cloud.google.com/compute/disks-image-pricing), [network](https://cloud.google.com/vpc/network-pricing), [BigQuery](https://cloud.google.com/bigquery/pricing), and [GCS](https://cloud.google.com/storage/pricing). Historical storage byte-hours, all request classes and transfer accounting remain incomplete; no free tier or zero transfer charge is assumed. EXTERNAL pose resources and jobs are excluded. The shared bill is not this batch's cost.

One VM served PG and the five-format lab, then its exact boot disk and two scoped rules were deleted with NotFound verification after all35 artifacts were recovered. Accepted M4 warehouse/transport identities remain only for M5 handoff until January2; labels alone do not delete resources. No recurring schedule, IAM expansion or retained-output mutation was introduced.

Fix1/fix2 correction cutoff 2026-12-04T03:03:38.120052+00:00: the updated scoped receipt includes the BQ-only fix1 rerun and minimal fix2 real interleaving recheck. Non-SCRIPT-parent billed bytes total 13,841,203,200; measured component estimate is now **USD 1.189029**. Prior1.144088USD cutoff remains historical. No new VM was created. Current storage forecasts include recorded fix1/fix2 tables, separate from unclassified historical byte-hours/request/transfer. Runtime refuses date moves and known changes outside the managed selection; actual under-fence revalidation is proved on fix2 identities.

## M6.1 Spark skew and tuning (2026-12-09)

The [cost receipt](../evidence/m6/cloud_cost_estimate.json) accounts for all five approved VMs. VM1 produced the original benchmark. VM2 ended during setup; VM3 and VM4 failed the fixture gate before generation or benchmarks. VM5 passed the container fixtures first, regenerated and hash-verified the canonical dataset, then ran the revised skew/cache/W6 cells. VM2 remains an owner-reported approximate duration; the other durations use creation through confirmed deletion.

| VM | Hours | Result |
|---|---:|---|
| 1 | 1.559356 | Original measurements recovered |
| 2 | ~0.400000 | Setup stopped; no benchmark |
| 3 | 0.677004 | Fixture failure; no benchmark |
| 4 | 0.575124 | Fixture failure; no benchmark |
| 5 | 1.314096 | Revised measurements and captures recovered |

M6.1 cumulative use is **4.525581 VM-hours / 16**, **5 VMs / 5**, and **USD 1.886080 estimated direct cost**. Compute is USD 1.758061, SSD USD 0.105390, and ephemeral IPv4 USD 0.022628. M6.1 ran no BigQuery job: billed BigQuery bytes are 0. This excludes the separate M6.2 workload and EXTERNAL resources. Estimates are not invoice-settled and exclude network transfer, taxes, credits, discounts and shared-bill adjustments.

Rates checked 2026-12-09: [n2-standard-8 on-demand compute](https://cloud.google.com/products/compute/pricing/general-purpose?hl=en) $0.388472/hour; [SSD persistent disk](https://cloud.google.com/compute/disks-image-pricing) $0.000232877/GiB-hour; [in-use external IPv4](https://cloud.google.com/vpc/pricing) $0.005/hour. The design uses an auto-delete 100 GiB SSD, an 8-hour DELETE TTL and immediate teardown after recovery. Final scoped VM/disk/firewall inventories are empty and project SSH keys are unchanged. No further M6 VM is allowed.

## M6.2 BigQuery partitioning and dbt refresh (2026-12-09)

[Measured report](../perf/bigquery_partition_cluster.md) and [cost receipt](../evidence/m6/bigquery_cost_estimate.json) cover 63,208,161,280 bytes billed (58.867 GiB) across the 20.2M-row partitioning/clustering experiment and six dbt runs. At the published $6.25/TiB on-demand analysis rate, query usage is **$0.359297 gross estimate**. The four retained tables total 31.529 GiB logical; their 14-day active logical storage is **$0.333777 forecast**, for **$0.693074 combined**. This is an estimate, not invoice-settled; shared free-tier use, credits, discounts and taxes are not assumed.

Rates checked 2026-12-09: [Google Cloud BigQuery pricing](https://cloud.google.com/bigquery/pricing), including $6.25/TiB on-demand analysis and active logical storage published at $0.000031507 per GiB-hour. The 14-day storage forecast converts directly from the published unit: 31.528973 GiB x 336 hours x $0.000031507/GiB-hour = $0.333777. The page's 1 TiB monthly example is consistent with the hourly rate. The dataset and tables remain in `m6_perf` with a 14-day expiration until owner acceptance; M6.2 used no VM. The private ledger records all submitted jobs, including one zero-billed failed metadata attempt; its 200 GiB cap was not approached.

## M7 streaming latency and labs (2026-12-10)

[Sanitized receipt](../evidence/m7/cost_estimate.json) records two ephemeral e2-standard-4 VMs (Debian 12, 50-GiB balanced boot disk, one in-use external IPv4 each; pseudonymous VM1 and VM2) with UTC creation and deletion times and their precision. Used **2 of 4** approved VMs and **6.585 of 12** approved VM-hours (VM1 0.13 h, an idle bring-up VM deleted before any code transfer; VM2 6.455 h, which carried the M7.2 latency runs, the late-data fixture and the M7.3 labs).

| Component | Formula | USD |
|---|---|---:|
| Compute | 6.585 h x 0.13402284 | 0.882540 |
| Boot disk | 6.585 h x 50 GiB x 0.000136986 | 0.045103 |
| External IPv4 | 6.585 h x 0.005 | 0.032925 |
| **Estimate** | | **0.960568 (reported as $0.961)** |

Rates checked 2026-12-09: [E2 standard 4](https://cloud.google.com/products/compute/pricing/general-purpose) $0.13402284/hour (Iowa); [balanced persistent disk](https://cloud.google.com/compute/disks-image-pricing) $0.000136986/GiB-hour; [in-use external IPv4](https://cloud.google.com/vpc/network-pricing) $0.005/hour. The 12-hour ceiling forecast was $1.7505. The estimate excludes network transfer, taxes, discounts and credits and is not an invoice reconciliation.

Timestamp precision is disclosed in the receipt: VM2's creation time was logged to the minute, so its duration is within 0.017 h of the figure; VM1's deletion time is approximate and the 0.13 h used is rounded up from 0.126 h (difference under USD 0.001). Teardown was verified by the orchestrator on 2026-12-10 16:50:19 ICT: no M7 instance, disk or firewall rule remained and project SSH-key metadata was unchanged. The raw inventory stays private because it names project resources. Reports: [M7.2 latency report](../perf/streaming_latency.md#cost).

## M6.3 unit-cost analysis (2026-12-11)

Three successful read-only jobs billed 73,400,320 bytes; one parse failure billed zero. At $6.25/TiB (BigQuery pricing, checked 2026-12-11), estimated gross analysis cost is **$0.000417**, bringing M6 to 63,281,561,600 bytes of the 200 GiB cap. [Receipt](../evidence/m6/unit_costs.json) and [unit-cost report](unit_costs.md). Soak and M4 estimates in that report describe other phases and are not added again to M6. No invoice was inspected.
