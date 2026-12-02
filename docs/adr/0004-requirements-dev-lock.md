# ADR-0004: Keep the standalone developer lock on Python 3.11

**Status:** Accepted

**Date:** 2026-12-01

## Context

The repository contains `requirements-dev.lock`, but no CI workflow or tracked command references it. Its header describes a Python 3.12.13 environment while the supported project range includes Python 3.11 and the CI install uses Python 3.11.

## Decision

Keep the standalone lock and regenerate it for Python 3.11 from the dev extra, constrained by `requirements-py311.lock`. Record the repository-relative compile command in the lock header.

## Alternatives considered

- Leave the lock targeting Python 3.12.13; this would make it stale for the supported CI runtime.
- Remove the unused lock; this would discard a developer convenience outside the phase plan.

## Consequences

The file remains optional and is not used by CI, while its contents can be synced in a Python 3.11 environment consistently with the main lock.

## Evidence

- `requirements-dev.lock`
- `requirements-py311.lock`
- Regeneration changed 0 existing pins in `requirements-py311.lock` and added 10 packages (mypy, pytest-cov, hypothesis and their dependencies).
