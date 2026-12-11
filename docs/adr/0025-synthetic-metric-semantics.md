# ADR 0025: Synthetic metric semantics

**Status:** Accepted for synthetic fixtures. Owner review pending.

## Context

The warehouse and reporting models need consistent meanings for discounts, rain and average order value. The synthetic source does not supply an approved business rule for real data.

## Decision

Represent `discount_pct` as a fraction, so 0.10 denotes 10%. A rainy day has precipitation greater than zero; zero is false and a missing measurement remains NULL. Derive average order value from the fulfilled sales proxy and distinct delivered orders in the current filter context rather than requiring a stored value.

## Alternatives considered

Treating missing precipitation as zero would conflate missing evidence with dry weather. Storing a fixed average risks applying it to the wrong filter context. Expressing discounts as whole percentages would conflict with source calculations.

## Consequences

These definitions support reproducible synthetic calculations; they are not approved financial or meteorological rules for real customers. See the [metric contract](../metric_contract.md), [warehouse tests](../evidence/m3/tests_receipt.json), and [Power BI replacement checks](../evidence/m3/powerbi_h5_replacement.json).
