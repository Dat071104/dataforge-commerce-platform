# ADR-0009: Measure peak memory with the platform's standard-library counter

**Status:** Accepted

**Date:** 2026-12-02

## Context

M2 generator receipts need a peak-memory value on the Windows development host and on the owner-approved Linux VM used for cross-platform runs. Windows exposes `PeakWorkingSetSize` through `GetProcessMemoryInfo`; the Linux VM does not expose that Windows API.

## Decision

Record `GetProcessMemoryInfo.PeakWorkingSetSize` on Windows. On Linux, record `resource.getrusage(RUSAGE_SELF).ru_maxrss`, converted from KiB to bytes, and include the measurement method in the receipt. Both paths use Python standard-library APIs.

## Alternatives considered

- Fail when the Windows counter is unavailable; this prevents the approved Linux SHA check and run receipts.
- Add a third-party process-monitoring dependency; this changes the lock and is unnecessary for one process's peak RSS.
- Omit peak memory on the VM; this leaves the heavy-run receipt incomplete.

## Consequences

The receipt value is a process peak resident-memory measure from the host OS. Reports identify the platform counter so measurements are comparable only when the measurement method is the same.

## Evidence

- [Generator run receipt](../evidence/m2/generator_runs.json)
- [Receipt measurement code](../../scripts/m2_generate_profile.py)
