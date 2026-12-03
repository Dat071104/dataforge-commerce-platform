# ADR 0015: Effective-Dated SCD2 History and Inferred-Member Key Retention

- **Status:** Accepted
- **Date:** 2026-12-03
- **Context:** `dim_customer` tracks customer attribute history over 2022–2025 synthetic data. Running a single `dbt snapshot` over a bulk load would assign the warehouse ingestion timestamp to every initial record, breaking historical as-of joins. Additionally, late-arriving facts may reference a customer ID before the dimension record arrives, requiring an inferred placeholder member whose surrogate key must remain valid when the real customer record arrives.
- **Options:**
  1. Build `dim_customer` solely via `dbt snapshot` at load time and generate a new surrogate key from `(customer_id, effective_from)` when real customer data arrives.
  2. Build `dim_customer` from `customers`, `customer_segments`, and `customer_changes` using business effective dates `[valid_from, valid_to)` starting at `signup_date`, with deterministic `STRING` SHA-256 surrogate keys and inferred-key retention on the first resolved version.
- **Decision:** Adopt Option 2 (`DD-M3.1-02`).
  - Surrogate keys use `TO_HEX(SHA256(TO_JSON_STRING(...)))` with explicit null normalization (`'__null__'`), and `__unknown__` uses the exact same `STRING` hash type.
  - First customer version starts at `signup_date`, subsequent versions use `effective_from`, intervals are half-open `[valid_from, valid_to)` with `valid_to IS NULL` for the single current row (`is_current = TRUE`), and equal-date duplicates are deterministically resolved/validated.
  - **First-version key exception:** When an inferred placeholder (`is_inferred = TRUE`) already exists for a `customer_id`, its reserved surrogate key (`hash(customer_id, '__inferred__')`) is retained when the customer's first real version is resolved rather than replaced by a newly hashed effective-date key, keeping existing fact foreign keys intact.
  - Facts join `dim_customer` strictly as-of the declared order event date (`order_date >= valid_from AND (valid_to IS NULL OR order_date < valid_to)`).
- **Cost Impact:** Deterministic SQL transformations inside `m3_dev`; avoids re-updating historical fact partitions when inferred dimensions resolve.
- **Reversibility:** Rebuild `dim_customer` and downstream incremental marts in `m3_dev` if key-allocation semantics change.
