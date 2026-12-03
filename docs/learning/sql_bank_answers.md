# SQL practice answers

Run against a disposable database loaded with v2 commerce data. Each linked file is an executable answer; results depend on the manifest.

## Q01

[SQL](../../sql/learning/sql_bank/q01.sql) — Join on the customer key; one row per order.

## Q02

[SQL](../../sql/learning/sql_bank/q02.sql) — COUNT(*) includes every order, regardless of NULL attributes.

## Q03

[SQL](../../sql/learning/sql_bank/q03.sql) — NOT EXISTS avoids NULL-sensitive NOT IN semantics; count returns a row even when empty.

## Q04

[SQL](../../sql/learning/sql_bank/q04.sql) — MIN/MAX ignore NULL inputs.

## Q05

[SQL](../../sql/learning/sql_bank/q05.sql) — COUNT(column) excludes NULLs; COUNT(*) does not.

## Q06

[SQL](../../sql/learning/sql_bank/q06.sql) — Distinct product keys avoid counting repeated purchases.

## Q07

[SQL](../../sql/learning/sql_bank/q07.sql) — Aggregate first, then rank the province totals.

## Q08

[SQL](../../sql/learning/sql_bank/q08.sql) — Use an explicit ROWS frame after reducing to one row per day.

## Q09

[SQL](../../sql/learning/sql_bank/q09.sql) — The first delta is NULL; missing calendar days are not filled.

## Q10

[SQL](../../sql/learning/sql_bank/q10.sql) — The sequence makes equal timestamps deterministic; deletes remain visible.

## Q11

[SQL](../../sql/learning/sql_bank/q11.sql) — Failed attempts are excluded; this is collection, not recognized revenue.

## Q12

[SQL](../../sql/learning/sql_bank/q12.sql) — All order statuses are included; numeric arithmetic preserves decimal values.

## Q13

[SQL](../../sql/learning/sql_bank/q13.sql) — EXISTS tests membership once per order, even with multiple promotions.

## Q14

[SQL](../../sql/learning/sql_bank/q14.sql) — Aggregate each side before joining; zero shipments remain in the result.

## Q15

[SQL](../../sql/learning/sql_bank/q15.sql) — Start-inclusive, end-exclusive intervals prevent boundary double matches.

## Q16

[SQL](../../sql/learning/sql_bank/q16.sql) — Remove duplicate dates before subtracting row numbers.

## Q17

[SQL](../../sql/learning/sql_bank/q17.sql) — This is an order-activity cohort: first order month and monthly activity include all order statuses, including cancelled and processing. Distinct monthly activity prevents multiple orders from inflating retention.

## Q18

[SQL](../../sql/learning/sql_bank/q18.sql) — Percentiles operate on per-order counts, not raw item rows.

## Q19

[SQL](../../sql/learning/sql_bank/q19.sql) — Preaggregate independent facts before joining. Differences can be legitimate.

## Q20

[SQL](../../sql/learning/sql_bank/q20.sql) — The plan is measured on the fixture. A common status can favor a sequential scan; estimates and actual timings are different concepts.
