# Paginated HTTP source

`dataforge.http_source.HttpSource` provides bounded HTTP reads with two pagination modes: RFC 8288 `Link` headers and cursor pagination through a caller-supplied cursor parameter and extractor. Callers inject a `requests.Session`, sleep function, and clock so tests can control network responses and time. `max_pages` is a hard cap; the result reports when additional pages were left unread.

## Retry and rate-limit behavior

| Response or failure | Behavior |
|---|---|
| Connection error or timeout | Retry within the configured retry count using capped exponential backoff. |
| HTTP 408, 425, 429, or 5xx | Retry. Honor `Retry-After` when present; it may be seconds or an HTTP date. Otherwise use exponential backoff. |
| GitHub HTTP 403 with `X-RateLimit-Remaining: 0` | Treat as rate-limited and wait until `X-RateLimit-Reset`, subject to the wait budget. |
| Other 4xx | Terminal error; do not retry. |
| Server-directed wait above `max_wait_s` | Fail with a rate-budget error rather than waiting without a bound. |

The default wait budget is 60 seconds. The default retry policy permits three retries after the first attempt, starting at 0.5 seconds and capping exponential backoff at 8 seconds. The token bucket requires an explicit `rate_per_s` and `burst` because upstream quotas differ.

## Idempotency and landing

The idempotency key is SHA-256 over the uppercased method, URL without credentials, sorted query/parameter pairs, and cursor. When a landing directory is configured, each successful page is stored as `<key>.json` with a sibling `<key>.manifest.json`. Both files are create-only. A repeat with the same key and body hash returns `NOOP`; a different body hash or incomplete existing landing fails closed without replacing files. In the public receipt, `canonical_request_sha256` is the idempotency key. Authorization headers are sent when supplied, but are not written to logs or manifests; sensitive URL components are redacted from stored metadata and exception messages avoid raw request details.

The key represents the request, not a point in time. Re-running the same request against a mutable endpoint (for example, a closed-pull list) after its contents change produces a different body for the same key and raises `IdempotencyConflictError`; this is intentional fail-closed behavior. A scheduled pull should use a per-run landing directory, such as a `run_date` partition, so each run can retain its own snapshot.

## GitHub example

Run the closed-pulls reader from the repository root:

~~~powershell
.\.venv\Scripts\python.exe scripts/m1_github_pulls.py
~~~

It reads `GET /repos/Dat071104/dataforge-commerce-platform/pulls?state=closed&per_page=20` without a token, uses a generic User-Agent, and stops after at most three pages. The example sets one request per minute with burst one for the unauthenticated quota. Page bodies and manifests land under the ignored `.local/m1/github_pulls/` directory. The script runs twice and verifies that the second run is a `NOOP` for every page. Its public receipt records page counts, PR-number bounds, response headers, elapsed time, idempotency keys, and body hashes; it contains no PR bodies or user e-mails.

Receipt: [GitHub pagination evidence](evidence/m1/w2_github_pagination.json).
