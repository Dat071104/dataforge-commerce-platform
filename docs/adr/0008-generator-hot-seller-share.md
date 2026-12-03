# ADR-0008: Meet the hot-seller share without flattening product popularity

**Status:** Accepted

**Date:** 2026-12-02

## Context

The large profile uses Zipf product popularity with exponent 1.1 across 5,000 products. Assigning the two most popular products to the two hot sellers would give them about 23.2% of item lines, above the required 12–18% share.

## Decision

Keep the Zipf exponent at 1.1 and assign the second- and third-ranked products to the two hot sellers. Their expected combined share is about 12.1% at the large product count. The most popular product belongs to another marketplace seller.

## Alternatives considered

- Assign the top two products to the hot sellers; the resulting share exceeds the target.
- Reduce the Zipf exponent; that changes the requested product popularity pattern.

## Consequences

The product distribution retains its Zipf shape while the two hot sellers stay inside the intended share band. The large run receipt records the observed share.

## Evidence

- [Popularity and seller assignment](../../src/dataforge/generator_v2/commerce.py)
- [M2 generator run measurements](../evidence/m2/generator_runs.json)
