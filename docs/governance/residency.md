# M8 data residency and regional cost note

**Observed lab location:** `us-central1`. M8.1 used synthetic data only. Storing or processing real Vietnamese personal data in a US region would be a cross-border scenario under Law 91/2025/QH15 Article 20; exceptions and the required impact-assessment steps require a real legal review. Choosing `asia-southeast1` (Singapore) still places data outside Vietnam and is not, by itself, a compliance determination.

## What a region move would change

| Component | Change to assess |
|---|---|
| BigQuery | Recreate/copy datasets in the destination region. Queries and clones must use compatible locations; a dataset's location cannot simply be edited in place. Recheck time-travel, expiry, labels, reservations, job location, and any transfer path. |
| Cloud Storage | Create destination-region buckets, copy objects, reapply lifecycle/retention, and update job inputs and outputs. Cross-region data movement can add transfer charges. |
| Artifact Registry | Create or replicate a regional repository, copy/push images, and update image references in builds and deployments. |
| Cloud Run | Deploy services/jobs in the target region and update schedules, triggers, secret references, and callers. The pricing page lists `us-central1` as Tier 1 and `asia-southeast1` as Tier 2. |
| Compute Engine VM | Recreate the VM and disks in a compatible zone/region; review subnets, firewall rules, service accounts, schedules, image references, and any fixed endpoints. VM and disk rates are region-dependent. |

## Dated public pricing comparison (2026-12-10)

This is a unit-rate comparison, not a full M5 monthly forecast. Public pages show selectable regional tables; the static page extract available for this review exposed the Iowa baseline but not every Singapore-selected SKU. No Cloud Billing Catalog/API or cloud inventory call was used to fill gaps.

| Service | Published price visible in the public page | Regional delta that can be stated |
|---|---|---|
| BigQuery on-demand analysis | The page lists `$6.25/TiB` beyond the first 1 TiB/month free tier. Its storage table lists active logical storage at `$0.000031507/GiB-hour` for the visible `us-central1` selection. | Singapore-specific query/storage prices were not retrievable from the static page view, so no regional delta is asserted. The M8.1 on-demand query estimate uses the US-central rate and is not an invoice. |
| Cloud Storage Standard | The visible `us-central1` Standard rate is `$0.000027397/GiB-hour`; the page provides a region selector and a data-transfer matrix. | The matrix prices a North America-to-Asia transfer at `$0.08/GiB`; 100 GiB on that one-time path is about `$8`. This is a transfer-only example, not a full migration bill. The Singapore storage unit rate was not independently extracted. |
| Artifact Registry | The public page lists regional and multi-regional storage at `$0.000136986/GiB-hour` above the monthly free allowance. | The page shows the same storage unit rate for regional and multi-regional repositories; image migration and network charges are separate. |
| Cloud Run | The pricing page lists active time at `$0.000024/vCPU-second` and `$0.0000025/GiB-second` in the visible rate table; `us-central1` is Tier 1 and `asia-southeast1` Tier 2. | The page establishes the tier change, but this review could not retrieve a Singapore-selected dollar rate from the public table, so no dollar multiplier is claimed. |
| Compute Engine E2 | The public page lists `e2-standard-2` at `$0.06701142/hour` for the visible Iowa selection. | The Singapore-selected E2 rate was not exposed in the static page view; no regional VM delta is asserted. Disk and network charges are additional. |

Sources: [BigQuery pricing](https://cloud.google.com/bigquery/pricing), [Cloud Storage pricing](https://cloud.google.com/storage/pricing), [Artifact Registry pricing](https://cloud.google.com/artifact-registry/pricing), [Cloud Run pricing](https://cloud.google.com/run/pricing), [Compute Engine general-purpose VM pricing](https://cloud.google.com/products/compute/pricing/general-purpose). Rates were consulted on 2026-12-10; prices and free-tier eligibility can change. A full regional delta needs the Singapore-selected rates plus actual VM hours, bucket/table/image sizes, and cross-region transfer volumes.
