# Dimensional bus diagram

```mermaid
flowchart LR
  D[dim_date] --> O[fct_order_line]
  C[dim_customer] --> O
  P[dim_product] --> O
  R[dim_province] --> O
  D --> W[fct_weather_daily]
  R --> W
  O --> S[mart_sales_weather_daily]
  W --> S
  D --> I[fct_inventory_daily]
  P --> I
```

The [bus matrix](bus_matrix.md) gives the full grains, date roles and dimensions. The diagram represents shared dimensional relationships; the mart aggregates each fact before joining.
