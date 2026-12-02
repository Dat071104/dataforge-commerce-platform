"""Bounded HTTP pagination, retry, and create-only landing primitives."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import TypeAlias
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests
from requests.utils import parse_header_links

logger = logging.getLogger(__name__)

ParamScalar: TypeAlias = str | int | float | bool
ParamValue: TypeAlias = ParamScalar | Sequence[ParamScalar | None] | None
Params: TypeAlias = Mapping[str, ParamValue]
CursorExtractor: TypeAlias = Callable[[object], str | None]
Sleep: TypeAlias = Callable[[float], None]
Clock: TypeAlias = Callable[[], float]
_SECRET_NAME = re.compile(r"token|password|secret|authorization", re.IGNORECASE)
_RETRYABLE_STATUSES = frozenset({408, 425, 429})
_SAFE_RESPONSE_HEADERS = frozenset({"link", "retry-after"})


class HttpSourceError(RuntimeError):
    """A safe, caller-facing HTTP source failure."""


class RetryExhaustedError(HttpSourceError):
    """The bounded retry budget was exhausted."""


class RateBudgetExceededError(HttpSourceError):
    """A server-directed wait exceeds the caller's rate budget."""


class IdempotencyConflictError(HttpSourceError):
    """An existing idempotency key has different or incomplete artifacts."""


@dataclass(frozen=True)
class HttpPage:
    """A successful response page and its safe landing metadata."""

    page_number: int
    url: str
    status_code: int
    headers: Mapping[str, str]
    body: bytes
    body_sha256: str
    idempotency_key: str
    elapsed_ms: float
    landing_status: str
    cursor: str | None


@dataclass(frozen=True)
class FetchResult:
    """Pages returned before pagination ended or reached max_pages."""

    pages: tuple[HttpPage, ...]
    truncated: bool


def _host_without_credentials(url: str) -> tuple[str, str, str, str]:
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        port = parsed.port
    except ValueError:
        raise HttpSourceError("request URL is invalid") from None
    if host is None or parsed.scheme.lower() not in {"http", "https"}:
        raise HttpSourceError("request URL must use HTTP or HTTPS")
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = host if port is None else f"{host}:{port}"
    return parsed.scheme.lower(), netloc, parsed.path or "/", parsed.query


def _parameter_pairs(params: Params | None) -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    if params is None:
        return pairs
    for name, value in params.items():
        if value is None:
            continue
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
            for item in value:
                if item is not None:
                    pairs.append((str(name), str(item)))
        else:
            pairs.append((str(name), str(value)))
    return pairs


def _request_params(params: Params | None) -> dict[str, str | list[str]] | None:
    """Convert canonical request values to the narrower requests parameter type."""
    if params is None:
        return None
    normalized: dict[str, str | list[str]] = {}
    for name, value in params.items():
        if value is None:
            continue
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
            normalized[str(name)] = [str(item) for item in value if item is not None]
        else:
            normalized[str(name)] = str(value)
    return normalized


def _canonical_url(url: str) -> tuple[str, list[tuple[str, str]]]:
    scheme, netloc, path, query = _host_without_credentials(url)
    query_pairs = parse_qsl(query, keep_blank_values=True)
    base_url = urlunsplit((scheme, netloc, path, "", ""))
    return base_url, query_pairs


def canonical_request_key(
    method: str,
    url: str,
    params: Params | None = None,
    cursor: str | None = None,
) -> str:
    """Hash a canonical request without URL credentials or header secrets."""
    safe_url, query_pairs = _canonical_url(url)
    all_params = sorted(query_pairs + _parameter_pairs(params))
    canonical = {
        "method": method.upper(),
        "url": safe_url,
        "params": all_params,
        "cursor": cursor,
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _safe_url(url: str) -> str:
    scheme, netloc, path, query = _host_without_credentials(url)
    safe_pairs = [
        (name, "[REDACTED]" if _SECRET_NAME.search(name) else value)
        for name, value in parse_qsl(query, keep_blank_values=True)
    ]
    return urlunsplit((scheme, netloc, path, urlencode(safe_pairs, doseq=True), ""))


class _TokenBucket:
    """Thread-safe token bucket driven by injected time and sleep functions."""

    def __init__(self, rate_per_s: float, burst: int, clock: Clock, sleep: Sleep) -> None:
        if not math.isfinite(rate_per_s) or rate_per_s <= 0:
            raise ValueError("rate_per_s must be a positive finite number")
        if burst < 1:
            raise ValueError("burst must be at least 1")
        self._rate_per_s = rate_per_s
        self._capacity = float(burst)
        self._tokens = float(burst)
        self._clock = clock
        self._sleep = sleep
        self._updated_at = clock()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            now = self._clock()
            elapsed = max(0.0, now - self._updated_at)
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate_per_s)
            self._updated_at = now
            if self._tokens < 1.0:
                wait_s = (1.0 - self._tokens) / self._rate_per_s
                self._sleep(wait_s)
                after_sleep = self._clock()
                elapsed = max(0.0, after_sleep - self._updated_at)
                self._tokens = min(
                    self._capacity, self._tokens + elapsed * self._rate_per_s
                )
                self._updated_at = after_sleep
            if self._tokens < 1.0:
                raise HttpSourceError("injected sleep did not advance the rate-limit clock")
            self._tokens -= 1.0


class HttpSource:
    """Fetch paginated HTTP JSON with bounded retries and optional safe landing."""

    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        sleep: Sleep = time.sleep,
        clock: Clock = time.time,
        rate_per_s: float,
        burst: int,
        max_pages: int = 10,
        max_retries: int = 3,
        backoff_base_s: float = 0.5,
        backoff_cap_s: float = 8.0,
        max_wait_s: float = 60.0,
        timeout: float | tuple[float, float] = (5.0, 40.0),
        landing_dir: Path | None = None,
    ) -> None:
        if max_pages < 1:
            raise ValueError("max_pages must be at least 1")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if backoff_base_s < 0 or backoff_cap_s < 0 or max_wait_s < 0:
            raise ValueError("retry waits cannot be negative")
        self._session = session if session is not None else requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._bucket = _TokenBucket(rate_per_s, burst, clock, sleep)
        self._max_pages = max_pages
        self._max_retries = max_retries
        self._backoff_base_s: float = backoff_base_s
        self._backoff_cap_s: float = backoff_cap_s
        self._max_wait_s = max_wait_s
        self._timeout = timeout
        self._landing_dir = landing_dir

    def fetch(
        self,
        url: str,
        *,
        params: Params | None = None,
        headers: Mapping[str, str] | None = None,
        method: str = "GET",
        dataset: str = "http_source",
        max_pages: int | None = None,
        cursor_param: str | None = None,
        next_cursor: CursorExtractor | None = None,
        landing_dir: Path | None = None,
    ) -> FetchResult:
        """Fetch Link pages by default, or cursor pages when both cursor args are set."""
        if (cursor_param is None) != (next_cursor is None):
            raise ValueError("cursor_param and next_cursor must be supplied together")
        page_limit = self._max_pages if max_pages is None else max_pages
        if page_limit < 1:
            raise ValueError("max_pages must be at least 1")
        base_params = dict(params or {})
        current_url = url
        current_params: Params | None = base_params or None
        current_cursor: str | None = None
        pages: list[HttpPage] = []
        truncated = False
        target_dir = landing_dir if landing_dir is not None else self._landing_dir

        for page_number in range(1, page_limit + 1):
            request_params = current_params
            if cursor_param is not None and current_cursor is not None:
                cursor_params = dict(base_params)
                cursor_params[cursor_param] = current_cursor
                request_params = cursor_params

            key = canonical_request_key(method, current_url, request_params, current_cursor)
            started_at = self._clock()
            response = self._request_with_retries(
                method=method,
                url=current_url,
                params=request_params,
                headers=headers,
                dataset=dataset,
            )
            body = bytes(response.content)
            body_sha256 = hashlib.sha256(body).hexdigest()
            safe_url = _safe_url(response.url or current_url)
            response_headers = self._selected_headers(response.headers)
            elapsed_ms = max(0.0, (self._clock() - started_at) * 1000.0)
            landing_status = "NOT_LANDED"
            if target_dir is not None:
                landing_status = self._land(
                    target_dir=target_dir,
                    key=key,
                    method=method,
                    url=safe_url,
                    status_code=response.status_code,
                    body=body,
                    body_sha256=body_sha256,
                )

            page = HttpPage(
                page_number=page_number,
                url=safe_url,
                status_code=response.status_code,
                headers=response_headers,
                body=body,
                body_sha256=body_sha256,
                idempotency_key=key,
                elapsed_ms=elapsed_ms,
                landing_status=landing_status,
                cursor=current_cursor,
            )
            pages.append(page)
            logger.info(
                "HTTP source page fetched",
                extra={
                    "dataset": dataset,
                    "status_code": response.status_code,
                    "idempotency_key": key,
                    "landing_status": landing_status,
                },
            )

            if next_cursor is not None and cursor_param is not None:
                payload: object = self._json_payload(response)
                extracted_cursor = next_cursor(payload)
                if extracted_cursor is None:
                    break
                if extracted_cursor == current_cursor:
                    raise HttpSourceError("cursor pagination did not advance")
                if page_number == page_limit:
                    truncated = True
                    break
                current_cursor = extracted_cursor
                current_url = url
                current_params = base_params or None
                continue

            next_url = self._next_link(response.headers.get("Link"), safe_url)
            if next_url is None:
                break
            if page_number == page_limit:
                truncated = True
                break
            current_url = next_url
            current_params = None

        return FetchResult(pages=tuple(pages), truncated=truncated)

    def _request_with_retries(
        self,
        *,
        method: str,
        url: str,
        params: Params | None,
        headers: Mapping[str, str] | None,
        dataset: str,
    ) -> requests.Response:
        for retry_index in range(self._max_retries + 1):
            self._bucket.acquire()
            try:
                response = self._session.request(
                    method=method,
                    url=url,
                    params=_request_params(params),
                    headers=headers,
                    timeout=self._timeout,
                )
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ContentDecodingError,
            ) as exc:
                if retry_index >= self._max_retries:
                    raise RetryExhaustedError(
                        f"request exhausted retries after {type(exc).__name__}"
                    ) from None
                delay = self._backoff_delay(retry_index)
                self._wait(delay)
                logger.info(
                    "HTTP source retry scheduled",
                    extra={
                        "dataset": dataset,
                        "attempt": retry_index + 1,
                        "delay_s": delay,
                        "reason": type(exc).__name__,
                    },
                )
                continue
            except requests.RequestException:
                raise HttpSourceError("request failed with a non-retryable client error") from None

            status = response.status_code
            if 200 <= status < 300:
                return response

            rate_limited_403 = (
                status == 403
                and response.headers.get("X-RateLimit-Remaining", "").strip() == "0"
            )
            retryable = (
                status in _RETRYABLE_STATUSES
                or status >= 500
                or rate_limited_403
            )
            if not retryable:
                raise HttpSourceError(f"HTTP {status} is terminal")
            if retry_index >= self._max_retries:
                raise RetryExhaustedError(f"HTTP {status} exhausted retries")

            server_delay = self._server_retry_delay(response, rate_limited_403)
            delay = (
                server_delay
                if server_delay is not None
                else self._backoff_delay(retry_index)
            )
            self._wait(delay)
            logger.info(
                "HTTP source retry scheduled",
                extra={
                    "dataset": dataset,
                    "attempt": retry_index + 1,
                    "delay_s": delay,
                    "reason": f"HTTP {status}",
                },
            )

        raise RetryExhaustedError("request exhausted retries")

    def _server_retry_delay(
        self,
        response: requests.Response,
        rate_limited_403: bool,
    ) -> float | None:
        delays: list[float] = []
        retry_after = self._parse_retry_after(response.headers.get("Retry-After"))
        if retry_after is not None:
            delays.append(retry_after)
        if rate_limited_403:
            reset = response.headers.get("X-RateLimit-Reset")
            if reset is not None:
                try:
                    delays.append(max(0.0, float(reset) - self._clock()))
                except ValueError:
                    pass
        if not delays:
            return None
        return max(delays)

    def _parse_retry_after(self, value: str | None) -> float | None:
        if value is None:
            return None
        try:
            return max(0.0, float(value.strip()))
        except ValueError:
            pass
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        return max(0.0, retry_at.timestamp() - self._clock())

    def _backoff_delay(self, retry_index: int) -> float:
        delay_s: float = self._backoff_base_s * (2.0**retry_index)
        if delay_s > self._backoff_cap_s:
            return self._backoff_cap_s
        return delay_s

    def _wait(self, delay_s: float) -> None:
        if delay_s > self._max_wait_s:
            raise RateBudgetExceededError("server retry wait exceeds max_wait_s")
        if delay_s > 0:
            self._sleep(delay_s)

    @staticmethod
    def _selected_headers(headers: Mapping[str, str]) -> dict[str, str]:
        return {
            name: value
            for name, value in headers.items()
            if name.lower() in _SAFE_RESPONSE_HEADERS or name.lower().startswith("x-ratelimit-")
        }

    @staticmethod
    def _next_link(link_header: str | None, base_url: str) -> str | None:
        if not link_header:
            return None
        for link in parse_header_links(link_header):
            relations = link.get("rel", "").split()
            candidate = link.get("url")
            if "next" in relations and candidate:
                return urljoin(base_url, candidate)
        return None

    @staticmethod
    def _json_payload(response: requests.Response) -> object:
        try:
            payload: object = response.json()
        except (requests.RequestException, ValueError):
            raise HttpSourceError("cursor pagination requires a valid JSON response") from None
        return payload

    def _land(
        self,
        *,
        target_dir: Path,
        key: str,
        method: str,
        url: str,
        status_code: int,
        body: bytes,
        body_sha256: str,
    ) -> str:
        body_path = target_dir / f"{key}.json"
        manifest_path = target_dir / f"{key}.manifest.json"
        manifest = {
            "schema_version": "dataforge.http-source.v1",
            "idempotency_key": key,
            "method": method.upper(),
            "url": url,
            "status_code": status_code,
            "body_sha256": body_sha256,
            "recorded_at_utc": datetime.fromtimestamp(
                self._clock(), tz=timezone.utc
            ).isoformat(timespec="seconds").replace("+00:00", "Z"),
        }
        manifest_bytes = json.dumps(
            manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8") + b"\n"

        if body_path.exists() or manifest_path.exists():
            return self._existing_landing_status(
                body_path=body_path,
                manifest_path=manifest_path,
                key=key,
                expected_body_sha256=body_sha256,
            )

        try:
            target_dir.mkdir(parents=True, exist_ok=True)
            self._write_exclusive(body_path, body)
            self._write_exclusive(manifest_path, manifest_bytes)
        except FileExistsError:
            return self._existing_landing_status(
                body_path=body_path,
                manifest_path=manifest_path,
                key=key,
                expected_body_sha256=body_sha256,
            )
        except OSError:
            raise HttpSourceError("could not create HTTP landing artifacts") from None
        return "WRITTEN"

    @staticmethod
    def _write_exclusive(path: Path, content: bytes) -> None:
        with path.open("xb") as target:
            target.write(content)
            target.flush()
            os.fsync(target.fileno())

    @staticmethod
    def _existing_landing_status(
        *,
        body_path: Path,
        manifest_path: Path,
        key: str,
        expected_body_sha256: str,
    ) -> str:
        if not body_path.is_file() or not manifest_path.is_file():
            raise IdempotencyConflictError("existing landing is incomplete; no files were replaced")
        try:
            existing_body = body_path.read_bytes()
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raise IdempotencyConflictError("existing landing is unreadable; no files were replaced") from None
        existing_sha = hashlib.sha256(existing_body).hexdigest()
        if (
            existing_sha == expected_body_sha256
            and manifest.get("idempotency_key") == key
            and manifest.get("body_sha256") == expected_body_sha256
        ):
            return "NOOP"
        raise IdempotencyConflictError(
            "existing landing has different content; no files were replaced"
        )
