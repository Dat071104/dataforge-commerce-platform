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
