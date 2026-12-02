# Merge conflict exercise

This file records a real, local merge conflict for the Week 1 version-control exercise.

## Public fetch source and limits

The receipt sample is the official NYC TLC taxi zone lookup, while Seattle weather stays the backward-compatible default. All public downloads are capped at 10 MiB and produce create-only, checksummed gzip artifacts with a manifest.

## Resolution

The conflicting edits proposed different wording for the public-fetch source and limits.
The resolution keeps the TLC taxi-zone receipt, Seattle backward-compatible default, and 10 MiB create-only checksummed gzip/manifest behavior; see the [merge graph](../evidence/m1/w1_conflict_graph.txt).
