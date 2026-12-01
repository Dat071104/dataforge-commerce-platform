"""Read a bounded, unauthenticated sample of closed repository pull requests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TypedDict

import requests

from dataforge.http_source import FetchResult, HttpPage, HttpSource

REPOSITORY_URL = "https://api.github.com/repos/Dat071104/dataforge-commerce-platform/pulls"
PARAMS = {"state": "closed", "per_page": 20}
HEADERS = {
    "User-Agent": "dataforge-http-source",
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}
LANDING_DIR = Path(".local/m1/github_pulls")
MAX_PAGES = 3
RATE_LIMIT_SUFFIXES = ("Limit", "Remaining", "Reset", "Used", "Resource")


class PageSummary(TypedDict):
    url: str
    status: int
    item_count: int
    first_pr_number: int | None
    last_pr_number: int | None
    headers: dict[str, str]
    elapsed_ms: float
    idempotency_key: str
    body_sha256: str
    landing_result: str


class RunSummary(TypedDict):
    pages: list[PageSummary]
    truncated: bool


def summarize_page(page: HttpPage) -> PageSummary:
    payload = json.loads(page.body)
    if not isinstance(payload, list):
        raise ValueError("GitHub pull response page is not a JSON array")
    numbers: list[int] = []
    for item in payload:
        if not isinstance(item, dict):
            raise ValueError("GitHub pull response contains a non-object item")
        number = item.get("number")
        if not isinstance(number, int):
            raise ValueError("GitHub pull response item has no integer number")
        numbers.append(number)

    available = {name.lower(): value for name, value in page.headers.items()}
    selected_headers = {"Link": available.get("link", "")}
    for suffix in RATE_LIMIT_SUFFIXES:
        selected_headers[f"X-RateLimit-{suffix}"] = available.get(
            f"x-ratelimit-{suffix.lower()}", ""
        )
    return {
        "url": page.url,
        "status": page.status_code,
        "item_count": len(payload),
        "first_pr_number": numbers[0] if numbers else None,
        "last_pr_number": numbers[-1] if numbers else None,
        "headers": selected_headers,
        "elapsed_ms": round(page.elapsed_ms, 3),
        "idempotency_key": page.idempotency_key,
        "body_sha256": page.body_sha256,
        "landing_result": page.landing_status,
    }


def summarize_run(result: FetchResult) -> RunSummary:
    return {
        "pages": [summarize_page(page) for page in result.pages],
        "truncated": result.truncated,
    }


def main() -> int:
    session = requests.Session()
    session.trust_env = False  # Do not import .netrc credentials or proxy auth.
    source = HttpSource(
        session=session,
        rate_per_s=1.0 / 60.0,
        burst=1,
        max_pages=MAX_PAGES,
        max_retries=3,
        backoff_base_s=0.5,
        backoff_cap_s=8.0,
        max_wait_s=60.0,
        timeout=(5.0, 40.0),
        landing_dir=LANDING_DIR,
    )
    first = source.fetch(
        REPOSITORY_URL,
        params=PARAMS,
        headers=HEADERS,
        dataset="github_closed_pulls",
    )
    second = source.fetch(
        REPOSITORY_URL,
        params=PARAMS,
        headers=HEADERS,
        dataset="github_closed_pulls",
    )
    first_summary = summarize_run(first)
    second_summary = summarize_run(second)
    if not second_summary["pages"] or any(
        page["landing_result"] != "NOOP" for page in second_summary["pages"]
    ):
        raise RuntimeError("second GitHub pull run did not return NOOP for every page")
    print(json.dumps({"run_1": first_summary, "run_2": second_summary}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
