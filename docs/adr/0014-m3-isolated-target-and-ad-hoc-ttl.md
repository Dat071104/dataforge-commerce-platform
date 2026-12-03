# ADR 0014: Isolated M3 Target (`m3_dev`), Ad-Hoc TTL Resources, and Direct Schema-Checked Raw Load

- **Status:** Accepted
- **Date:** 2026-12-03
- **Context:** DataForge retains historical Week-5/Week-7/Week-9 datasets (`dbt_week7*`, `dbt_weather_mini3`, `pii_safe`, `restricted_pii`, `dataforge_dq`) and Terraform state under strict read-only boundaries. Building the M3 dimensional warehouse with `dbt build --target dev` or modifying retained Terraform roots risks overwriting or deleting retained evidence. Furthermore, loading 64.5 million physical CSV rows locally into Parquet would require chunked conversion or large local staging before upload.
- **Options:**
  1. Reuse the `dev` target or add multiple datasets (`m3_dev_raw`, `m3_dev_core`) managed in existing Terraform state.
  2. Create one isolated ad-hoc BigQuery dataset (`m3_dev`) and one isolated GCS bucket with 30-day table/object expiration, enforce single-dataset routing and disabled DQ hooks in dbt (`target: m3_dev`), and load CSV parts directly into BigQuery using explicit schemas from `contracts/commerce/*.yaml`.
- **Decision:** Adopt Option 2 (`DD-M3.1-01`).
  - Add target `m3_dev` in `dbt/dataforge/profiles.example.yml` (`schema: m3_dev`, `maximum_bytes_billed: 53687091200`, `job_execution_timeout_seconds: 900`).
  - Update `generate_schema_name.sql` so `m3_dev` always resolves to `m3_dev` (overriding `pii_safe`/`restricted_pii`/`dataforge_dq`), update `dq_write_results.sql` to fail closed if `DATAFORGE_DQ_RESULTS_ENABLED=true` on `m3_dev`, and add `m3_assert_isolated_target()` + pre-run manifest boundary validation.
  - Configure `dbt_project.yml` with mutually exclusive target-aware enablement so `--target m3_dev` excludes legacy models/snapshots/tests/exposures while existing CI selectors remain unchanged.
  - Upload verified source CSV files (`dt=` ingestion partitions) with create-only preconditions (`if_generation_match=0`) and load them directly into `raw_*` BigQuery tables using explicit schemas (`null_marker=""`, `allow_quoted_newlines=false`, no `autodetect`), reconciling physical rows against manifest unique and duplicate counts.
- **Cost Impact:** Bounded BigQuery load (free batch load from GCS into BigQuery), 30-day storage/lifecycle on `m3_dev` and the M3 GCS bucket, and no recurring compute or Terraform state churn.
- **Reversibility:** Drop `m3_dev` and delete objects in the isolated M3 bucket (or allow the 30-day TTL/lifecycle to expire them); revert the `m3_dev` target/guard commits without touching retained datasets or Terraform state.
