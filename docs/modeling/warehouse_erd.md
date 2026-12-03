# DataForge M3 Warehouse ERD & Model Inventory

## Entity-relationship diagram

```mermaid
erDiagram
    dim_date ||--o{ fct_order_line : "order_date_key"
    dim_date ||--o{ fct_payment : "payment_date_key"
    dim_date ||--o{ fct_return : "return_date_key"
    dim_date ||--o{ fct_order_fulfillment : "ordered/paid/shipped/delivered"
    dim_date ||--o{ fct_inventory_daily : "snapshot_date_key"
    dim_date ||--o{ fct_weather_daily : "observation_date_key"

    dim_province ||--o{ fct_order_line : "ship_to_province_key"
    dim_province ||--o{ fct_payment : "ship_to_province_key"
    dim_province ||--o{ fct_return : "ship_to_province_key"
    dim_province ||--o{ fct_order_fulfillment : "ship_to_province_key"
    dim_province ||--o{ fct_weather_daily : "province_key"

    dim_customer ||--o{ fct_order_line : "customer_key (SCD2 as-of order_date)"
    dim_customer ||--o{ fct_payment : "customer_key (SCD2 as-of order_date)"
    dim_customer ||--o{ fct_return : "customer_key (SCD2 as-of order_date)"
    dim_customer ||--o{ fct_order_fulfillment : "customer_key (SCD2 as-of order_date)"

    dim_product ||--o{ fct_order_line : "product_key"
    dim_product ||--o{ fct_return : "product_key"
    dim_product ||--o{ fct_inventory_daily : "product_key"

    dim_junk_flags ||--o{ fct_order_line : "junk_flags_key"
    dim_junk_flags ||--o{ fct_payment : "junk_flags_key"
    dim_junk_flags ||--o{ fct_return : "junk_flags_key"

    dim_promotion ||--o{ bridge_order_promotion : "promotion_key"
    fct_order_line }o--o{ bridge_order_promotion : "order_id"

    dim_date ||--o{ mart_sales_weather_daily : "date_key"
    dim_province ||--o{ mart_sales_weather_daily : "province_key"
    dim_date ||--o{ mart_order_reconciliation : "order_date_key"
    dim_province ||--o{ mart_order_reconciliation : "province_key"
    dim_customer ||--o{ mart_order_reconciliation : "customer_key"
```

## Source & model inventory (`m3_dev` dataset)

All M3 relations land inside the single isolated dataset `m3_dev` using explicit table prefixes. Legacy Week-5/7/9 models are disabled when `--target m3_dev` is active.

### 1. Raw landing tables (`raw_*`, 18 tables)

`raw_geography`, `raw_customers`, `raw_customer_segments`, `raw_products`, `raw_orders`, `raw_order_items`, `raw_payments`, `raw_shipments`, `raw_returns`, `raw_inventory`, `raw_weather_daily`, `raw_sellers`, `raw_product_sellers`, `raw_customer_changes`, `raw_promotions`, `raw_order_promotions`, `raw_shipment_items`, `raw_order_changes`.

### 2. Staging views (`models/staging/commerce/stg_commerce__*`, 18 views)

1:1 with each `raw_*` table: explicit casting, column renaming, deterministic `QUALIFY ROW_NUMBER()` deduplication, and soft-delete extraction (`stg_commerce__order_changes` ordered by `change_seq`).

### 3. Intermediate models (`models/intermediate/{commerce,weather}/int_*`)

- `int_commerce__orders_current`: reconciles `orders` base snapshot with latest `order_changes` by `change_seq` (`is_deleted` flag, excluding hard-deleted IDs absent from snapshot).
- `int_commerce__customer_scd2_history`: builds continuous `[valid_from, valid_to)` effective-dated history from `customers`, `customer_segments`, and `customer_changes`, with equal-date validation and inferred-key retention.
- `int_commerce__product_enriched`: joins `products`, `product_sellers` (`is_primary = true`), and `sellers`.
- `int_commerce__order_payments_agg`: pre-aggregates payments per `order_id` (`first_paid_date`, successful collections, attempt counts).
- `int_commerce__order_shipments_agg`: pre-aggregates `shipments` and `shipment_items` per `order_id` (`first_shipped_date`, `last_delivered_date`, completeness against ordered item count).
- `int_commerce__order_returns_agg`: pre-aggregates `returns` per `order_id` and `order_item_id`.
- `int_weather__daily_synthetic`: validates and normalizes `stg_commerce__weather_daily`.

### 4. Core & domain marts (`models/marts/{core,sales,ops,commerce,weather}/`)

- **Core dimensions & bridge (`marts/core/`):** `dim_date`, `dim_province`, `dim_product`, `dim_customer`, `dim_promotion`, `dim_junk_flags`, `bridge_order_promotion`.
- **Core facts (`marts/core/`):** `fct_order_line`, `fct_payment`, `fct_return`, `fct_order_fulfillment`, `fct_inventory_daily`.
- **Weather fact (`marts/weather/`):** `fct_weather_daily`.
- **Domain marts (`marts/sales/`, `marts/commerce/`):** `mart_sales_weather_daily` (contracted v1), `mart_order_reconciliation` (contracted v1).
- **Masked/governed consumer views (`marts/commerce/`, M3.4):** masked consumer views over customer-facing confidential dimensions/marts.

### 5. Comparison & legacy baseline (`m3_dev` only, added in M3.3)

- `cmp_obt_order_lines`, `cmp_dv_hub_*`, `cmp_dv_link_*`, `cmp_dv_sat_*` under `models/comparison/`.
- `legacy_baseline_*` scratch copies inside `m3_dev` for `audit_helper`-equivalent parity proof before/after moving week-named SQL into `models/legacy/`.
