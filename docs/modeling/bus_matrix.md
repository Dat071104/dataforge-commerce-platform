# DataForge Enterprise Bus Matrix (M3 Warehouse)

This bus matrix adapts the DataForge dimensional architecture to the 18 synthetic commerce and weather contracts in `contracts/commerce/*.yaml`, `sql/schema/001_init.sql`, and `sql/schema/v2/001_generator_v2.sql`.

## Architectural boundaries

1. **Inventory grain (no warehouse dimension):** `inventory` is defined at `snapshot_date × product_id` with global stock counts and reorder points (`sql/schema/001_init.sql`). No warehouse identifier exists in the source contracts; a warehouse dimension (`dim_warehouse`) is recorded strictly as a future schema extension and is never fabricated in current models.
2. **Metric semantics (`docs/metric_contract.md`):** Fulfilled sales proxy (`delivered` order-line net value), collected payments (`success`), and completed refunds (`completed`) are governed by their own event dates (`order_date`, `payment_date`, `return_date`). Accounting-recognized revenue is undefined.
3. **Weather provenance:** Commerce `weather_daily` observations carry `source = 'synthetic'` and span the two-year synthetic window (2024–2025). They are kept separate from historical real Open-Meteo ERA5 API slices (`weather_mini3`).
4. **Fact-to-fact isolation:** Row-level facts are never joined directly. Cross-process marts (`mart_sales_weather_daily`, `mart_order_reconciliation`) pre-aggregate each fact independently to the shared target grain before joining.

## Enterprise bus matrix

| Business process / Mart | Fact type | Grain | Date role(s) | `dim_date` | `dim_province` | `dim_customer` (SCD2) | `dim_product` (SCD1) | `dim_promotion` (via bridge) | `dim_junk_flags` |
|---|---|---|---|---|---|---|---|---|---|
| `fct_order_line` | Transaction | 1 row per `order_item_id` (excluding hard-deleted orders) | `order_date` | ✓ | ✓ (ship-to) | ✓ (as-of `order_date`) | ✓ | ✓ (via `bridge_order_promotion`) | ✓ (`order_status`, `is_deleted`) |
| `fct_payment` | Transaction | 1 row per `payment_id` (all attempts) | `payment_date` | ✓ | ✓ (order ship-to) | ✓ (as-of `order_date`) | — | — | ✓ (`payment_status`, `payment_method`) |
| `fct_return` | Transaction | 1 row per `return_id` | `return_date` | ✓ | ✓ (order ship-to) | ✓ (as-of `order_date`) | ✓ (via `order_items`) | — | ✓ (`return_status`) |
| `fct_order_fulfillment` | Accumulating snapshot | 1 row per `order_id` | `ordered_date`, `first_paid_date`, `first_shipped_date`, `last_delivered_date` | ✓ (4 roles) | ✓ (ship-to) | ✓ (as-of `order_date`) | — | — | ✓ (`order_status`, `is_deleted`, `is_partial_shipment`) |
| `fct_inventory_daily` | Periodic snapshot | 1 row per `snapshot_date × product_id` (global) | `snapshot_date` | ✓ | — (global; no RLS) | — | ✓ | — | — |
| `fct_weather_daily` | Periodic snapshot | 1 row per `province_id × observation_date` | `observation_date` | ✓ | ✓ (observation) | — | — | — | — (`source = 'synthetic'`) |
| `mart_sales_weather_daily` | Drill-across aggregate | 1 row per `province_id × calendar_date` | `calendar_date` | ✓ | ✓ (ship-to sales / observation weather) | — | — | — | — |
| `mart_order_reconciliation` | Order reconciliation mart | 1 row per `order_id` | `order_date` | ✓ | ✓ (ship-to) | ✓ (as-of `order_date`) | — | — | ✓ (`order_status`, `is_deleted`) |

## Geography role distinction

- **Sales & fulfillment geography:** order ship-to province (`orders.province_id`).
- **Customer historical geography:** customer residence province as-of `order_date` (`dim_customer.province_id`).
- **Weather geography:** observation province (`weather_daily.province_id`).
- **Inventory geography:** none (`global` across all provinces).
