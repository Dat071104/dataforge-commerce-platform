# ADR-0005: Define a deterministic CDC reference dedupe contract

**Status:** Accepted

**Date:** 2026-12-01

## Context

The streaming CDC window uses `(order_id, source_lsn, transaction_order)` to identify a transaction event. The envelope schema permits `source_lsn` and `transaction_order` to be null. A pure-Python reference is needed to compare deterministic examples and property-test replay behavior. If two rows share a key but have different payloads, choosing by input order would make the reference dependent on how rows arrived.

## Decision

Treat the key as `(non-empty order_id, nullable integer source_lsn, nullable integer transaction_order)`. Sort null key components before integer values. Absorb exact duplicate rows. Reject conflicting payloads for the same key, and return rows ordered by the key. This defines an explicit input contract for the reference oracle; it does not claim that Spark's arbitrary duplicate selection is a safe conflict policy.

## Alternatives considered

- Keep the first duplicate: output changes when input order changes.
- Keep the last duplicate: output changes when input order changes.
- Keep an arbitrary duplicate as Spark dropDuplicatesWithinWatermark may do: no deterministic reference result for a conflict.
- Reject every row with a null sequence component: this would disagree with the existing nullable envelope schema.

## Consequences

Property tests can assert shuffle invariance and replay idempotency over valid events. Conflicting duplicate keys fail early, so a future Spark parity test must either enforce this input contract or compare the conflict boundary explicitly.

## Evidence

- `src/dataforge/cdc_reference.py`
- `labs/streaming_cdc/windows.py`
- `tests/property/`
