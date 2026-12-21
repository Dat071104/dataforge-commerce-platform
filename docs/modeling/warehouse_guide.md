# Dimensional warehouse guide

The synthetic commerce warehouse uses one isolated dataset, `m3_dev`, with
conformed calendar/province/product/customer dimensions and separate transaction,
accumulating and periodic facts. [Bus matrix](bus_matrix.md),
[grain register](grain_table.md), [ERD](warehouse_erd.md) and
[conventions](warehouse_conventions.md) define the interfaces and business limits.
Global inventory has product/day grain and no province security key. Synthetic
weather uses the same province/day conformance; it is not blended with API history.

## Build and verify

Run live commands only through `scripts/m3_dbt.py` with a private OAuth profile.
The controller parses and validates node destinations, headers and hooks before
the warehouse write lifecycle, then validates compiled read-only model queries.
Source contracts remain under `contracts/commerce/`; the raw loader preserves
physical duplicates and staging rejects conflicting keys.

Customer history uses business-effective half-open intervals, first-version
inferred-key retention and a complete version-log check. Product is SCD1.
Ongoing snapshots are observation history and do not manufacture bulk history.
Incremental fact writes use an explicit fixture date/lookback. Scalar historical
validation runs before each affected model's mutation even when its current
input is empty. Old corrections or empty replacement dates require explicit
rebuild/backfill, rather than a promise that a short window repairs every change.
[History decision](../adr/0016-customer-history-restatement.md) and
[correction guard](../adr/0017-bounded-history-correction-guard.md).

[Build and persisted output controls](../evidence/m3/build_controls.json) record
two identical bounded reruns over all materialized gold relations and the ongoing
snapshot. [Correction receipt](../evidence/m3/build_fix1_receipt.json) covers
empty inputs, incomplete customer logs and exact promotion allocation.
[Independent tests](../evidence/m3/tests_receipt.json) record the separate unit
and model/data lifecycles and disclose integration/spec adjustments. Unchanged
input equality is repeatability evidence, not a substitute for negative fixtures.

## Compare layouts and preserve legacy

[Star/OBT/mini Vault measurements](star_vs_obt_vs_vault.md) compare fixed query
results before bytes and latency, with explicit cache/order/build/storage limits.
The mini Vault is a learning decomposition of accepted gold, not production CDC.
[Legacy compatibility](../evidence/m3/legacy_relocation_receipt.json) preserves
identities and byte-equivalent SQL while moving only week-named SQL files.
[Mini2 parity](../evidence/m3/legacy_mini2_parity.json) uses preserved PostgreSQL
controls and explicitly reconciles the older soft-delete metric policy.

## Catalog and governance

[Catalog receipt](../evidence/m3/catalog_receipt.json) binds real warehouse
metadata to sanitized manifest/catalog artifacts. The Pages job embeds both
payloads offline, with no cloud credentials. Deployment is NOT VERIFIED until
the owner merges and the actual Pages deployment is checked; a generated file
alone is not publication evidence.

[Governance receipt](../evidence/m3/governance_receipt.json) separates measured
metadata coverage from authorization. Current business IDs are synthetic,
classified identifiers; consumer views tokenize natural IDs and use bounded
queries. Existing direct-PII policy tags are not attached to semantically unrelated
business IDs. Enforcement remains PENDING where no suitable existing reference
was identified; raw-access denial is NOT VERIFIED. No IAM, taxonomy, data-policy
or authorized-view grant change is implied by a masked projection. HR policy
hooks are declared unused; no HR entities are built.

## Power BI and handoff

[Source pack](../../dashboards/M3/README.md) documents cardinality/direction,
role-playing dates, promotion residual allocation and province RLS with global
inventory. [H-5 replacement evidence](../evidence/m3/powerbi_h5_replacement.json)
checks live safe-view endpoint/RLS columns and SQL equivalents for every measure
on the exact imported week, for all provinces and HCM.

[H-5 Desktop verification](../evidence/m3/powerbi_h5_desktop_receipt.json) PASSED
on 2026-12-21: Power BI Desktop 2.161.851.0 refreshed 15 tables from `m3_dev`
(local scratch copy only, interactive owner sign-in, no publish) and Power BI
Modeling MCP 1.0.1 DAX queries matched 24/24 gold controls (All provinces and
`HCM_Province_Viewer`, delta 0). Real captures: [model view](../screenshots/m3/m3_model_view_REAL.png),
[RLS GlobalInventory](../screenshots/m3/m3_rls_hcm_view_as_REAL.png),
[RLS Executive](../screenshots/m3/m3_rls_hcm_executive_REAL.png),
[Executive All provinces](../screenshots/m3/m3_executive_sales_REAL.png) and
[DAX gold controls](../screenshots/m3/m3_dax_gold_controls_REAL.png). W3-05 is
**MET**. Public captures were verified free of account/project/local-path
identifiers; private originals stay in private scratch.

The owner merges the stacked PRs in order and updates each child branch. No
release, schedule, soak or M4 work is started by this batch. Accepted raw/gold and
the new isolated landing bucket are retained only until their approved expirations.
The [cost ledger](../finops/cost_ledger.md) distinguishes gross list-price estimates,
storage forecasts and actual invoices; the owner verifies billed amounts.
