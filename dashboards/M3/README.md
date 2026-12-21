# M3 warehouse Power BI source pack

**Power BI H-5 Desktop verification PASSED (2026-12-21).** Power BI Desktop 2.161.851.0 refreshed all 15 tables from `m3_dev` on a private scratch copy with owner interactive BigQuery sign-in and no cloud publish. Power BI Modeling MCP 1.0.1 DAX queries matched all 24 gold controls (`Q_ALL` and `Q_HCM` under `HCM_Province_Viewer`, delta = 0). W3-05 is **MET**.

- [Desktop provenance receipt](../../docs/evidence/m3/powerbi_h5_desktop_receipt.json)
- [SQL/schema replacement receipt](../../docs/evidence/m3/powerbi_h5_replacement.json)
- [Gold controls](../../docs/evidence/m3/powerbi_gold_controls.json)

Real Desktop captures (public copies verified to contain 0 account emails/names, 0 GCP project IDs, 0 credentials and 0 local paths; Desktop was in unsigned-in state showing `Sign in`; private originals retained in private scratch):

- [Model view](../../docs/screenshots/m3/m3_model_view_REAL.png): 15 tables, 32 relationships, 5 inactive date roles, many-to-many bridge, `fct_inventory_daily` disconnected from `dim_province`.
- [View as HCM_Province_Viewer · GlobalInventory](../../docs/screenshots/m3/m3_rls_hcm_view_as_REAL.png): global inventory unchanged (`1.26M` = 1,261,195), HCM rain days `6.00`.
- [View as HCM_Province_Viewer · Executive](../../docs/screenshots/m3/m3_rls_hcm_executive_REAL.png): HCM cards `54.84bn` / `11.93K` / `4.60M` / `11.85bn` / `63.75bn` / `20.73bn`.
- [Executive (All provinces)](../../docs/screenshots/m3/m3_executive_sales_REAL.png): six cards `154.24bn` / `33.50K` / `4.60M` / `32.64bn` / `179.23bn` / `58.27bn`.
- [DAX Query View control equality](../../docs/screenshots/m3/m3_dax_gold_controls_REAL.png): All-provinces 12-row PASS result (`Success (1262.9 ms)`); HCM 12-row PASS came from the MCP role-impersonated query.

During live Desktop DAX execution the DAX reserved keyword variable `VAR Weight` in `Campaign Allocated Sales` was renamed to `VAR AllocationWeight` (algebraically identical, zero semantic change). The canonical `GcpProject` sentinel remains `__CONFIGURE_PROJECT_LOCALLY__`; the real project ID was injected only into the private scratch copy and is not recorded. No report, dataset, credential or project identity is published to Power BI Service.

To re-run locally: open `DataForgeM3/DataForgeM3.pbip` on a machine with adequate RAM. Configure `GcpProject`
locally and sign in through the supported BigQuery connector. No credential or
real project identity is embedded. The default import window is December 25–31,
2025, chosen to bound local memory on the demonstration computer. Change both
date parameters together and regenerate gold controls before claiming equality.
The calendar remains complete for 2022–2026; dimension histories are imported.
No report, page or visual calendar/date filter is declared in the committed PBIR.
The imported fact population is the native query window, not a calendar selection.
`USERELATIONSHIP` selects a relationship and does not invent a selected week:
Collections by Order Date therefore sums all imported payment-date rows in the
unfiltered calendar context. The delivery-role count uses the imported order-date
cohort with non-null delivery dates, without an extra delivery-date week bound.
The replacement receipt cites each DAX definition and native import by file/line.

The model imports version-1 consumer views only. Synthetic natural business IDs
are deterministic SHA-256 tokens; conformed surrogate keys remain unchanged.
Views do not grant permissions or prove raw-access denial. Financial facts and
marts retain their independent grains and event dates.

Relationships are single-direction. Order/payment/refund dates are separate
active roles on their own facts; fulfillment paid/shipped/delivered dates and
payment/return order dates are inactive roles. Measures use `USERELATIONSHIP`.
Fulfillment role measures describe the imported order cohort, not all orders
whose later delivery might fall in the week. The marked calendar column is
`dim_date.calendar_date`; automatic date/time is disabled.

The one many-to-many edge filters order lines from the deduplicated promotion
bridge, through tokenized order IDs. Campaign allocated sales iterates bridge
weights and order aggregates; campaign totals are not added without allocation.
Orders without promotions contribute to total fulfilled sales but not campaign
allocated sales. Six-decimal weights use a floating model column; gold equality
is checked on displayed currency precision, not binary floating bit identity.

`HCM_Province_Viewer` filters `dim_province` to HCM and therefore regional commerce
and weather facts. Inventory has calendar/product paths and stays global under
that role. Product/customer master labels are synthetic/global; this is a demo
role, not production identity-based authorization. The reusable security-dimension
pattern is a scoped geography dimension filtering relevant facts; an HR extension
would substitute an authorized department dimension, and is not built here.

[Gold controls](../../docs/evidence/m3/powerbi_gold_controls.json) cover the exact
import window with no province filter and with HCM. The replacement [SQL/schema receipt](../../docs/evidence/m3/powerbi_h5_replacement.json) verifies both scopes, including
the unchanged global-inventory control. The H-5 [desktop receipt](../../docs/evidence/m3/powerbi_h5_desktop_receipt.json) records the live Desktop refresh, the five real captures, MCP DAX control equality, capture SHA-256/byte provenance and the redaction verification for the same controls.

Connector and relationship references:

- [Microsoft BigQuery connector](https://learn.microsoft.com/en-us/power-query/connectors/google-bigquery)
- [Native query function](https://learn.microsoft.com/en-us/powerquery-m/value-nativequery)
- [Relationship filter direction](https://learn.microsoft.com/en-us/dotnet/api/microsoft.analysisservices.tabular.crossfilteringbehavior)

Run `python dashboards/M3/validate_model.py` for source checks. This does not start
Desktop, configure credentials, publish to the Power BI Service, or certify future
model edits; H-5 Desktop/DAX verification is recorded in the desktop receipt above.
