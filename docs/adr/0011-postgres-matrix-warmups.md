# ADR-0011: Reduce EXPLAIN warm-ups when the matrix projects beyond six hours

**Status:** Accepted

**Date:** 2026-12-02

## Context

The M2 EXPLAIN matrix measures 10 queries across five independent database states. Some queries may run near the 15-minute statement timeout, so two warm-ups for every query and state can exceed the planned six-hour matrix window.

## Decision

Run an initial V0 probe for each query. If its projected matrix runtime exceeds six hours, use one warm-up per state and retain all five measured runs. Otherwise keep two warm-ups.

## Alternatives considered

- Always run two warm-ups; the projected matrix may exceed the six-hour window.
- Reduce measured runs; this violates the required n=5 and weakens the comparison.

## Consequences

The report records the probe projection and warm-up count. The median still uses five measured timings for every query and state.

## Evidence

- [Matrix runner](../../scripts/m2_pg_scale.py)
- The runtime probe and selected warm-up count are included in the matrix receipt.
