# ADR-0006: Keep generator v2 separate and freeze the small profile

**Status:** Accepted

**Date:** 2026-12-02

## Context

The existing small generator is a deterministic pure-Python fixture consumed by baseline workflows. New scale and anomaly requirements need monthly NumPy streams, Polars output, manifests, and additional entities, while the original fixture remains a useful compatibility contract.

## Decision

Implement `medium`, `large`, and `daily` in `dataforge.generator_v2`. Keep `small` on the existing generator path and freeze all 11 CSV hashes plus its provenance marker in a golden test. Use 60,000 orders for medium and 4,000,000 for large; validate medium against the 0.9–1.3 million total-row target and large against the 20 million minimum.

The first M2.1 commit combines the pre-edit golden fixture with the M1 review follow-ups because both B-R0 and B-R1 specify the first commit. The golden hashes are captured before any generator implementation edits.

## Alternatives considered

- Replace the legacy generator in place; this would change its column bytes and make the baseline fixture less reliable.
- Split B-R0 and B-R1 into separate first commits; both cannot then be the first commit.
- Commit review fixes before capturing the golden output; that would weaken the guarantee that the fixture reflects the unchanged generator.

## Consequences

The default CLI remains backward compatible, and `small` can be used without loading NumPy or Polars. Scale-specific code and its contracts can evolve independently.

## Evidence

- [Frozen small-profile fixture](../../tests/fixtures/generator_small_golden.json)
- [Small-profile golden test](../../tests/generator_v2/test_small_golden.py)
- [Generator v2 package](../../src/dataforge/generator_v2/)

The frozen legacy marker uses native text newlines: CRLF on Windows and LF on POSIX. Its golden fixture records an exact byte hash for each OS; the eleven CSV byte hashes are shared. Both marker hashes are derived from the same frozen baseline content, and no fields are omitted from verification.
