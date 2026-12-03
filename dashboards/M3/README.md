# M3 warehouse Power BI source pack

**Desktop behavior NOT VERIFIED.** This PBIP/PBIR/TMDL pack has structural checks,
not a completed Desktop refresh or RLS/DAX execution proof. H-5 remains pending
Owner waived screenshots because of host RAM limits. W3-05 is PARTIAL; model structure and measure-definition SQL equivalents are verified in the replacement receipt, while Desktop rendering and DAX-engine execution remain NOT VERIFIED.

Optional later owner validation: open `DataForgeM3/DataForgeM3.pbip` on a machine with adequate RAM. During this batch no Desktop application is launched. Configure `GcpProject`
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
the unchanged global-inventory control. Optional future Desktop checks are model view, View-as-role,
fulfilled-sales-proxy page and DAX/gold total comparison. No real images were created for this batch.

Connector and relationship references:

- [Microsoft BigQuery connector](https://learn.microsoft.com/en-us/power-query/connectors/google-bigquery)
- [Native query function](https://learn.microsoft.com/en-us/powerquery-m/value-nativequery)
- [Relationship filter direction](https://learn.microsoft.com/en-us/dotnet/api/microsoft.analysisservices.tabular.crossfilteringbehavior)

Run `python dashboards/M3/validate_model.py` for source checks. This does not start
Desktop, configure credentials, publish to the Power BI Service, or certify DAX.
