# ADR-0003: Require explicit HTTP source rate limits

**Status:** Accepted

**Date:** 2026-12-01

## Context

The reusable HTTP source may call APIs with different quotas and burst policies. A convenient module-wide rate can be too fast for a constrained upstream or unnecessarily slow for a permissive one. Retries also need a finite wait budget so one job cannot wait indefinitely for a server.

## Decision

Require each HttpSource caller to provide rate_per_s and burst. The unauthenticated GitHub pull reader uses one request per minute with burst one, a three-page maximum, and at most six page reads across its two verification runs. Retry behavior is bounded to three retries, exponential backoff capped at eight seconds, a 60-second maximum wait, and a 5/40-second connect/read timeout.

## Alternatives considered

- Set one request-per-second module default: convenient, but it can exceed an upstream API quota over a longer run.
- Omit the token bucket: allows bursts that may trigger rate limiting.
- Wait indefinitely for Retry-After or a rate-limit reset: can leave a batch blocked without bound.

## Consequences

Every caller states its upstream rate and burst explicitly. The GitHub example uses the unauthenticated quota conservatively. Pages, retries, waits, and landing artifacts remain bounded and injectable for deterministic tests.

## Evidence

- [HTTP source design and operations](../ingestion_http_source.md)
- [HTTP source tests](../../tests/test_http_source.py)
- [GitHub pagination receipt](../evidence/m1/w2_github_pagination.json)
