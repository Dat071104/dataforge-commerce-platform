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
