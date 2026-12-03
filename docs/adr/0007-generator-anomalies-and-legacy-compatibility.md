# ADR-0007: Keep delivery anomalies additive to the legacy schema

**Status:** Accepted

**Date:** 2026-12-02

## Context

The existing raw schema and marts consume 11 stable commerce tables. Scale realism requires redelivery duplicates, customer changes, promotions, shipment-item allocation, and order change events, but changing legacy table columns would break existing SQL and learning examples.

## Decision

Keep the 11 legacy table column lists unchanged. Put exact redelivery rows in the `orders`, `order_items`, and `payments` landing files and record their counts in the manifest. Store new seller, promotion, shipment-item, customer-change, and order-change facts in additive tables under `raw`.

The loader validates exact duplicate content, removes those duplicates during staging, and rejects conflicting primary keys. Hard-delete events are retained only in `order_changes`; their abandoned draft keys do not appear in snapshot tables.

## Alternatives considered

- Add change, seller, or promotion columns to existing tables; this changes their published schemas and consumers.
- Hide duplicate delivery in the loader without recording it; this would make source anomalies unobservable.
- Represent hard deletes as rows in the snapshot; that would contradict snapshot absence and create orphan risk.

## Consequences

Existing Week 7 SQL continues to read the same 11 raw tables. M2.2 and M3 can opt into the new entities while observing and measuring the delivery anomalies.

## Evidence

- [Commerce table contracts](../../contracts/commerce/)
- [Additive v2 DDL](../../sql/schema/v2/001_generator_v2.sql)
- [Generator v2 implementation](../../src/dataforge/generator_v2/)
