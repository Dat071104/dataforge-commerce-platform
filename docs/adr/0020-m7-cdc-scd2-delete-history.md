# ADR-0020: Preserve hard deletes as SCD2 history

**Status:** Accepted for M7.1.

**Date:** 2026-12-09

## Context

The streaming sink must retain a valid customer history after a delete. SCD2 intervals use `[valid_from, valid_to)`, and a later re-insert must not make the deleted period appear live. The Week 7 snapshot proof represents hard deletes as a new record.

## Decision

On a delete event, close the current live version at `source.ts_ms` and open a deleted version from the delete before-image. The deleted version has `is_deleted=true`, `is_current=true`, and `valid_to=NULL`. A later re-insert closes that row and opens a live version. Ignore Kafka tombstones after the delete.

## Alternatives

- Mark the live row deleted in place and leave no open version.
- Close the live row and omit a deleted version.

Both alternatives lose the state needed to answer as-of queries during the deleted interval or violate the one-open-row history contract.

## Consequences

- Readers that need only active customers filter `is_deleted=false`.
- Delete replay is guarded by source LSN and transaction order.
- The customer CDC implementation and the independent parity fixture use the same rule.
