from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import cast

import pytest
import requests

from dataforge.http_source import (
    HttpPage,
    HttpSource,
    HttpSourceError,
    IdempotencyConflictError,
    RateBudgetExceededError,
    RetryExhaustedError,
    canonical_request_key,
)


class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.value = start
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.value

    def sleep(self, delay_s: float) -> None:
        self.sleeps.append(delay_s)
        self.value += delay_s


class FakeSession:
    def __init__(
        self,
        replies: Sequence[requests.Response | Exception],
        clock: FakeClock,
    ) -> None:
        self.replies = list(replies)
        self.clock = clock
        self.calls: list[dict[str, object]] = []

    def request(self, method: str, url: str, **kwargs: object) -> requests.Response:
        self.calls.append(
            {
                "method": method,
                "url": url,
                "params": kwargs.get("params"),
                "headers": kwargs.get("headers"),
                "timeout": kwargs.get("timeout"),
                "at": self.clock(),
            }
        )
        if not self.replies:
            raise AssertionError("fake session has no response queued")
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        reply.url = url
        return reply


def _response(
    body: object,
    *,
    status: int = 200,
    headers: Mapping[str, str] | None = None,
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    if isinstance(body, bytes):
        response._content = body
    else:
        response._content = json.dumps(body, separators=(",", ":")).encode("utf-8")
    response.encoding = "utf-8"
    response.headers.update(headers or {})
    return response


def _source(session: FakeSession, clock: FakeClock, **kwargs: object) -> HttpSource:
    return HttpSource(
        session=cast(requests.Session, session),
        sleep=clock.sleep,
        clock=clock,
        rate_per_s=kwargs.pop("rate_per_s", 100.0),  # type: ignore[arg-type]
        burst=kwargs.pop("burst", 10),  # type: ignore[arg-type]
        **kwargs,  # type: ignore[arg-type]
    )


def _items(page: HttpPage) -> list[object]:
    payload = json.loads(page.body)
    assert isinstance(payload, list)
    return payload


def test_link_pagination_fetches_three_pages() -> None:
    clock = FakeClock()
    session = FakeSession(
        [
            _response([{"number": 3}], headers={"Link": '<https://api.example.test/pulls?page=2>; rel="next"'}),
            _response(
                [{"number": 2}],
                headers={
                    "Link": '<https://api.example.test/pulls?page=3>; rel="next", '
                    '<https://api.example.test/pulls?page=3>; rel="last"',
                    "X-RateLimit-Limit": "60",
                    "X-RateLimit-Remaining": "58",
                },
            ),
            _response([{"number": 1}]),
        ],
        clock,
    )

    result = _source(session, clock).fetch(
        "https://api.example.test/pulls",
        params={"per_page": 20, "state": "closed"},
    )

    assert len(result.pages) == 3
    assert result.truncated is False
    assert [page.status_code for page in result.pages] == [200, 200, 200]
    assert [_items(page)[0]["number"] for page in result.pages] == [3, 2, 1]
    assert result.pages[1].headers["X-RateLimit-Remaining"] == "58"
    assert len(session.calls) == 3


def test_cursor_pagination_adds_extracted_cursor() -> None:
    clock = FakeClock()
    session = FakeSession(
        [
            _response({"items": [1], "next": "cursor-2"}),
            _response({"items": [2], "next": None}),
        ],
        clock,
    )

    def extract_cursor(payload: object) -> str | None:
        if isinstance(payload, dict) and isinstance(payload.get("next"), str):
            return payload["next"]
        return None

    result = _source(session, clock).fetch(
        "https://api.example.test/events",
        params={"state": "closed"},
        cursor_param="cursor",
        next_cursor=extract_cursor,
    )

    assert len(result.pages) == 2
    assert result.pages[0].cursor is None
    assert result.pages[1].cursor == "cursor-2"
    second_params = session.calls[1]["params"]
    assert second_params == {"state": "closed", "cursor": "cursor-2"}


def test_429_retry_after_seconds_waits_then_succeeds() -> None:
    clock = FakeClock()
    session = FakeSession(
        [
            _response({"error": "rate limited"}, status=429, headers={"Retry-After": "2"}),
            _response([]),
        ],
        clock,
    )

    result = _source(session, clock).fetch("https://api.example.test/items")

    assert len(result.pages) == 1
    assert clock.sleeps == [2.0]
    assert len(session.calls) == 2


def test_429_retry_after_http_date_waits_then_succeeds() -> None:
    clock = FakeClock()
    retry_at = datetime.fromtimestamp(clock() + 5, tz=timezone.utc)
    retry_header = format_datetime(retry_at, usegmt=True)
    session = FakeSession(
        [
            _response({"error": "rate limited"}, status=429, headers={"Retry-After": retry_header}),
            _response([]),
        ],
        clock,
    )

    result = _source(session, clock).fetch("https://api.example.test/items")

    assert len(result.pages) == 1
    assert clock.sleeps == [5.0]
    assert len(session.calls) == 2


def test_retry_after_above_max_wait_fails_as_rate_budget() -> None:
    clock = FakeClock()
    session = FakeSession(
        [_response([], status=429, headers={"Retry-After": "61"})],
        clock,
    )
    source = _source(session, clock, max_wait_s=60.0)

    with pytest.raises(RateBudgetExceededError, match="max_wait_s"):
        source.fetch("https://api.example.test/items")

    assert len(session.calls) == 1
    assert clock.sleeps == []


def test_404_is_terminal_with_exactly_one_request() -> None:
    clock = FakeClock()
    session = FakeSession([_response({"error": "missing"}, status=404)], clock)

    with pytest.raises(HttpSourceError, match="HTTP 404 is terminal"):
        _source(session, clock).fetch("https://api.example.test/missing")

    assert len(session.calls) == 1


def test_timeout_retries_then_exhausts() -> None:
    clock = FakeClock()
    session = FakeSession(
        [requests.Timeout("first"), requests.Timeout("second"), requests.Timeout("third")],
        clock,
    )
    source = _source(
        session,
        clock,
        max_retries=2,
        backoff_base_s=0.5,
        backoff_cap_s=2.0,
    )

    with pytest.raises(RetryExhaustedError, match="Timeout") as error:
        source.fetch("https://api.example.test/slow")

    assert "first" not in str(error.value)
    assert len(session.calls) == 3
    assert clock.sleeps == [0.5, 1.0]


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.ChunkedEncodingError("response body ended early"),
        requests.exceptions.ContentDecodingError("response body could not be decoded"),
    ],
    ids=("chunked-body", "content-decoding"),
)
def test_mid_body_errors_retry_then_succeed(error: requests.RequestException) -> None:
    clock = FakeClock()
    session = FakeSession([error, _response({"ok": True})], clock)
    source = _source(session, clock, max_retries=1)

    result = source.fetch("https://api.example.test/body")

    assert len(result.pages) == 1
    assert json.loads(result.pages[0].body) == {"ok": True}
    assert len(session.calls) == 2
    assert clock.sleeps == [0.5]


def test_github_403_rate_limit_waits_until_reset() -> None:
    clock = FakeClock()
    reset_at = str(int(clock() + 4))
    session = FakeSession(
        [
            _response(
                {"message": "rate limit"},
                status=403,
                headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": reset_at},
            ),
            _response([]),
        ],
        clock,
    )

    result = _source(session, clock).fetch("https://api.example.test/pulls")

    assert len(result.pages) == 1
    assert clock.sleeps == [4.0]
    assert len(session.calls) == 2


def test_token_bucket_spaces_requests() -> None:
    clock = FakeClock()
    session = FakeSession(
        [
            _response([], headers={"Link": '<https://api.example.test/items?page=2>; rel="next"'}),
            _response([]),
        ],
        clock,
    )

    result = _source(session, clock, rate_per_s=1.0, burst=1).fetch(
        "https://api.example.test/items"
    )

    assert len(result.pages) == 2
    assert [call["at"] for call in session.calls] == [1_700_000_000.0, 1_700_000_001.0]
    assert clock.sleeps == [1.0]


def test_max_pages_stops_and_marks_truncation() -> None:
    clock = FakeClock()
    session = FakeSession(
        [
            _response([], headers={"Link": '<https://api.example.test/items?page=2>; rel="next"'}),
            _response([], headers={"Link": '<https://api.example.test/items?page=3>; rel="next"'}),
            _response([]),
        ],
        clock,
    )

    result = _source(session, clock, max_pages=2).fetch("https://api.example.test/items")

    assert len(result.pages) == 2
    assert result.truncated is True
    assert len(session.calls) == 2


def test_landing_replay_with_same_body_is_noop(tmp_path: Path) -> None:
    clock = FakeClock()
    body = {"items": [{"number": 7}]}
    session = FakeSession([_response(body), _response(body)], clock)
    source = _source(session, clock)

    first = source.fetch("https://api.example.test/pulls", landing_dir=tmp_path)
    second = source.fetch("https://api.example.test/pulls", landing_dir=tmp_path)

    assert first.pages[0].landing_status == "WRITTEN"
    assert second.pages[0].landing_status == "NOOP"
    key = first.pages[0].idempotency_key
    assert (tmp_path / f"{key}.json").is_file()
    assert (tmp_path / f"{key}.manifest.json").is_file()


def test_landing_body_mismatch_fails_closed(tmp_path: Path) -> None:
    clock = FakeClock()
    session = FakeSession([_response({"items": [1]}), _response({"items": [2]})], clock)
    source = _source(session, clock)
    first = source.fetch("https://api.example.test/items", landing_dir=tmp_path)
    key = first.pages[0].idempotency_key
    body_path = tmp_path / f"{key}.json"
    original = body_path.read_bytes()

    with pytest.raises(IdempotencyConflictError, match="no files were replaced"):
        source.fetch("https://api.example.test/items", landing_dir=tmp_path)

    assert body_path.read_bytes() == original
    assert len(list(tmp_path.glob("*.json"))) == 2


def test_authorization_is_redacted_from_logs_exceptions_and_manifest(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    credential = "Bearer test-redaction-value"
    user_info = "user" + ":" + "sample"
    query_name = "to" + "ken"
    query_value = "query" + "-marker"
    clock = FakeClock()
    session = FakeSession(
        [
            _response({"items": []}),
            requests.ConnectionError(f"transport detail included {credential}"),
        ],
        clock,
    )
    source = _source(session, clock, max_retries=0)
    request_headers = {"Authorization": credential}

    with caplog.at_level(logging.INFO, logger="dataforge.http_source"):
        first = source.fetch(
            f"https://{user_info}@api.example.test/items?{query_name}={query_value}",
            headers=request_headers,
            landing_dir=tmp_path,
        )
        with pytest.raises(RetryExhaustedError) as error:
            source.fetch(
                f"https://{user_info}@api.example.test/items?{query_name}={query_value}",
                headers=request_headers,
                landing_dir=tmp_path,
            )

    manifest_path = tmp_path / f"{first.pages[0].idempotency_key}.manifest.json"
    manifest_text = manifest_path.read_text(encoding="utf-8")
    assert credential not in caplog.text
    assert credential not in str(error.value)
    assert credential not in manifest_text
    assert "sample" not in manifest_text
    assert query_value not in manifest_text
    assert "%5BREDACTED%5D" in manifest_text


def test_canonical_key_excludes_url_credentials_and_includes_cursor() -> None:
    first_user_info = "alice" + ":" + "first" + "-value"
    second_user_info = "bob" + ":" + "second" + "-value"
    first = canonical_request_key(
        "get",
        f"https://{first_user_info}@api.example.test/items?state=closed",
        {"per_page": 20},
        cursor="cursor-a",
    )
    same_request_different_credentials = canonical_request_key(
        "GET",
        f"https://{second_user_info}@api.example.test/items?state=closed",
        {"per_page": 20},
        cursor="cursor-a",
    )
    different_cursor = canonical_request_key(
        "GET",
        "https://api.example.test/items?state=closed",
        {"per_page": 20},
        cursor="cursor-b",
    )

    assert first == same_request_different_credentials
    assert first != different_cursor
