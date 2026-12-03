# Normalization walkthrough: order sheet to a star

The fixture is a hand-made 12-order sheet, with two products per order, four customers, two provinces, two categories and an optional order promotion. It uses the vocabulary of the [v2 commerce generator](../generator_v2.md); it is deliberately smaller than generated production-scale fixtures. Each SQL file resets only `norm_lab`, so run it in a disposable database. The integration test runs all five files in order and executes their PostgreSQL assertions.

| Stage | Anomaly or dependency | Change and executable evidence |
|---|---|---|
| Raw | `products = P1,P2` stores a repeating group. Inserting another product requires parsing a cell. | [Raw sheet](../../sql/learning/normalization/01_raw_denormalized.sql): 12 orders expand to 24 lines. |
| 1NF | Atomic product cells allow line addressing, but category and price repeat across orders. Updating a product requires updating every occurrence. | [1NF](../../sql/learning/normalization/02_first_normal_form.sql): key `(order_id,line_no)`, no commas, 24 lines. |
| 2NF | On the line key, order attributes depend only on `order_id`; product attributes depend on `product_id`. A product cannot be inserted without an order in the original sheet. | [2NF](../../sql/learning/normalization/03_second_normal_form.sql): separate orders and products from lines; assert observed functional dependencies with `count(DISTINCT (...))`. Product attributes occur only in product. |
| 3NF | `customer_id -> province_id -> region` is transitive. Deleting the last order in a province would lose its region association. | [3NF](../../sql/learning/normalization/04_third_normal_form.sql): customer and geography own these attributes. Order promotion stays on the order; the star uses a separate promotion dimension. Region is absent from customers and orders. Rejoin and compare with 1NF using `EXCEPT` in both directions. |
| Star | Analytics benefits from descriptive dimensions and directly aggregatable facts. | [Star](../../sql/learning/normalization/05_star_schema.sql): duplicate province/region into the customer dimension intentionally, store quantity and gross amount on the order-line fact, assert unique grain, foreign keys, and unchanged totals. |

Functional dependencies are business rules, not conclusions established solely by a sample. The fixture assertions catch violations of those rules in this example; they cannot prove that future data will obey them. Keys and foreign keys enforce the intended relationships. The 2NF design keeps product attributes out of line even though the order line references that product.

## Grain and measures

| Object | Grain | Meaning |
|---|---|---|
| `sheet` | One order | Repeating products in a cell; teaching input only. |
| `line` / `fact_line` | One `(order_id,line_no)` | Quantity belongs to the selected order line. |
| `product` / `dim_product` | One product | Fixture price and category are fixed attributes. |
| `customer` / `dim_customer` | One customer | Fixture geography is fixed; no synthetic history is implied. |

The raw expanded amount is `quantity * unit_price`; both the 1NF relation and star total 7,200 fixture currency units. The star deliberately repeats geography in a dimension, reducing joins for grouping. This is controlled denormalization for OLAP; the 3NF model emphasizes independent updates for OLTP. Neither sample models price history, tax, returns or recognized revenue. Real DataForge metrics follow the [metric contract](../metric_contract.md), and the production warehouse remains separate from `norm_lab`.

## Run

```powershell
$env:RUN_POSTGRES_TESTS = '1'
.\.venv\Scripts\python.exe -m pytest -q tests/learning/test_normalization_sql.py
```

The test creates a uniquely named database, runs assertions, and drops only that database. CI's existing `pipeline` PostgreSQL stage discovers this test. A passing CI run is execution evidence; course completion and mentor review remain human decisions.