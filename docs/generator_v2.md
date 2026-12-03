# Generator v2

Generator v2 produces deterministic synthetic commerce data for local PostgreSQL and warehouse exercises. It is a separate package under `src/dataforge/generator_v2`; the existing `small` profile continues to use `src/dataforge/generator.py` and its original CSV layout.

## Profiles

| Profile | Orders | Customers | Products | Business dates | Output intent |
|---|---:|---:|---:|---|---|
| `small` | 3,000 by default | 300 | 60 | 2022-01-01 through 2022-03-31 | Frozen legacy fixture; `--orders` and `--seed` remain supported. |
| `medium` | 60,000 | 6,000 | 100 | 2024-01-01 through 2025-12-31 | About one million rows across all tables. |
| `large` | 4,000,000 | 400,000 | 5,000 | 2024-01-01 through 2025-12-31 | More than 20 million deduplicated rows; used by M2.2 and M3. |
| `daily` | Seasonal large-profile daily average | Generated operation identities | Large-profile product vocabulary | One requested date | OLTP change operations in JSON Lines format. |

`medium`, `large`, and `daily` use seed 42 by default. Their complete profile specification, table row counts, file sizes, and hashes are in `_MANIFEST.json`. The manifest SHA-256 excludes the version and timestamp blocks so the same seed and specification remain comparable across machines. It covers the profile, seed, specification, per-file hashes, table counts, and anomaly counts.

`daily` produces one day at the large profile's average daily order rate, multiplied by that date's seasonality. Its `operations.jsonl` rows use the exact keyword fields accepted by `incremental.source.append_change`. Status cancellations represent the small number of soft deletes supported by that operational contract. Re-sent event lines keep their original `change_id` and content; generation validates them with the offline source contract and writes no operational database.

`total_lines` counts deduplicated data rows across every table. File row counts include redeliveries; table totals record both physical and deduplicated rows. `manifest_sha256` is the stable identity for the deduplicated dataset.

## Calendar and commerce behavior

Order dates are sampled within each month using compound daily multipliers:

- The 14 days before Tet use `1.6`; the day before Tet through day +5 use `0.4`.
- Tet dates are 2024-02-10, 2025-01-29, and 2026-02-17.
- 11/11 uses `3.0`; 12/12 uses `2.5`.
- The final three days and first two days of a month use `1.25` for payday.
- Weekends use `1.1`.

Each table and month receives an independent NumPy PCG64 stream derived from `(seed, table ID, month)`. Generation writes one business month at a time. Item line counts are sampled from 2 through 8 with a mean of 5.05. The line rows use integer VND prices and discounts stored at four decimal places.

Run receipts measure peak working set with the Windows `GetProcessMemoryInfo` counter. The Part X Linux VM uses the standard-library `resource.getrusage(RUSAGE_SELF).ru_maxrss` value, converted to bytes; the receipt records which counter was used.

Product selection follows Zipf popularity with `s=1.1`. Two hot sellers own the second and third ranked products; their expected combined item share at the large product count is 12.1%. The most popular product remains with another marketplace seller so the hot-seller share stays within the 12–18% target without flattening product popularity.

Customer province weights are HCM 0.36, HN 0.30, DN 0.08, and 0.052 for each of the other five provinces. These use the eight province IDs already present in DataForge weather data. At large scale the observed order shares are checked against each weight within one percentage point.

Every customer has a version 1 change beginning at the synthetic signup date. Twenty percent of customers receive a second segment version within the business range; about 2% of those changes are recorded 1–30 days after their effective date. The legacy `customer_segments` table is derived from this history with start-inclusive, end-exclusive ranges and one open version per customer.

Promotion windows align with Tet, 11/11, 12/12, and monthly payday campaigns. Orders can link to zero, one, or two promotions through `order_promotions`; each link falls inside the promotion window.

About 6% of delivered orders have one or two failed payment attempts before successful payment. Successful payment events may be split, but their amounts sum exactly to the delivered order's net item total. About 4% of delivered item lines have returns. About 8% of delivered multi-item orders use two shipments; `shipment_items` assigns every item of a shipped order to exactly one shipment. Inventory has one product snapshot per day, and synthetic weather has one daily row for each of the eight provinces.

## Delivery and change anomalies

The three legacy landing tables `orders`, `order_items`, and `payments` contain about 0.1% exact redelivery rows. Their counts are explicit in the manifest, and the PostgreSQL loader removes only exact duplicates before inserting into the raw tables.

`order_changes` provides an ordered event history with `change_seq`, `order_id`, `op`, `status`, `is_deleted`, `updated_at`, and `recorded_at`:

- About 2% of update events arrive 1–72 hours late.
- About 1% of change rows are physically out of `change_seq` order in their monthly part files.
- About 0.5% of orders have two updates with the same `updated_at`; `change_seq` breaks the tie.
- About 0.3% of snapshot orders have a soft-delete update and remain in `orders`.
- Hard-delete `D` events apply only to same-day abandoned drafts with no snapshot, items, payments, or shipments.

Replaying the journal in `change_seq` order reproduces each `orders` status. Hard-deleted keys do not occur in snapshot tables.

## Layout, manifest, and contracts

Static tables use `part-0000.csv`. Dated tables use `part-YYYY-MM.csv`; order-derived child tables use the order's month so their relationships can be checked one month at a time. Customer signups may begin in 2022, so customer change and segment parts can predate the 2024 commerce range.

Each profile output is create-only. A non-empty directory without a matching manifest is refused. A matching profile, seed, and specification with the same file hashes prints `NOOP`; changed or extra files fail closed.

The 18 commerce tables each have an ODCS v3 contract under `contracts/commerce/`. The generator's validator checks header order, logical types, required fields, primary keys after exact-row deduplication, enum values, and foreign keys. The legacy weather contracts under `contracts/` remain in place for their existing consumers. PostgreSQL v2 DDL adds only new tables under `raw`.

## CLI

```powershell
.\.venv\Scripts\dataforge.exe generate --orders 3000 --seed 42
.\.venv\Scripts\dataforge.exe generate --profile medium --seed 42
.\.venv\Scripts\dataforge.exe generate --profile large --seed 42
.\.venv\Scripts\dataforge.exe generate --profile daily --seed 42 --date 2026-01-02
```

Named profiles default to `.local/m2/data/<profile>-seed<seed>/`; daily includes its date in the directory name. `--out PATH` selects a different create-only directory. `small` stays on the original destination and does not import Polars or NumPy.

## HR extension interface

`--domain hr` is a documented interface stub and raises `NotImplementedError` before creating output. The future domain uses `departments`, `positions`, `employees`, `employee_changes` with effective dates, and `compensation`. It shares the commerce seed and manifest format. Salary and national ID are predeclared as PII fields. The stub is in `contracts/hr/README.md`.

## Measured profile runs

The [profile run receipts](evidence/m2/generator_runs.json) record medium, daily, and two large runs. Both large runs produced 64,489,240 logical rows with the same manifest SHA-256. The retained dataset contains 365 data files (3,113,303,710 bytes); every file was verified after transfer. Linux and Windows medium manifests also match. Large peak resident memory was 2,333,835,264 bytes on the first run and 2,304,294,912 bytes on the second. These are synthetic data measurements.
