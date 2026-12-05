"""PR lifecycle guards for Week 9 build and cleanup workflows (RFC-001 A8 / R-22)."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

IN_FLIGHT_STATUSES = frozenset({"queued", "in_progress", "waiting", "pending", "requested"})
DEFAULT_POLL_INTERVAL_SECONDS = 15.0
DEFAULT_WAIT_TIMEOUT_SECONDS = 900.0


@dataclass(frozen=True)
class BuildGateDecision:
    should_proceed: bool
    reason: str
    pr_state: str
    merged: bool
    head_sha: str
    head_repo_id: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "should_proceed": self.should_proceed,
            "reason": self.reason,
            "pr_state": self.pr_state,
            "merged": self.merged,
            "head_sha": self.head_sha,
            "head_repo_id": self.head_repo_id,
        }


@dataclass(frozen=True)
class CleanupGateDecision:
    should_cleanup: bool
    reason: str
    pr_state: str
    merged: bool
    awaited_run_ids: tuple[int, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "should_cleanup": self.should_cleanup,
            "reason": self.reason,
            "pr_state": self.pr_state,
            "merged": self.merged,
            "awaited_run_ids": list(self.awaited_run_ids),
        }


def _gh_api_json(endpoint: str) -> Any:
    completed = subprocess.run(
        ["gh", "api", endpoint],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(completed.stdout)


def fetch_pull_request(repository: str, pr_number: int) -> dict[str, Any]:
    return dict(_gh_api_json(f"repos/{repository}/pulls/{pr_number}"))


def fetch_workflow_runs(repository: str, workflow_file: str = "week9-dataops.yml") -> list[dict[str, Any]]:
    combined: dict[int, dict[str, Any]] = {}
    for event_name in ("pull_request_target", "workflow_dispatch"):
        for status in ("in_progress", "queued", "waiting"):
            payload = _gh_api_json(
                f"repos/{repository}/actions/workflows/{workflow_file}/runs"
                f"?event={event_name}&status={status}&per_page=100"
            )
            for run in payload.get("workflow_runs", []):
                run_id = int(run.get("id") or 0)
                if run_id:
                    combined[run_id] = run
    return list(combined.values())


def fetch_pr_reviews(repository: str, pr_number: int) -> list[dict[str, Any]]:
    payload = _gh_api_json(f"repos/{repository}/pulls/{pr_number}/reviews?per_page=100")
    return list(payload) if isinstance(payload, list) else []


def fetch_pr_comments(repository: str, pr_number: int) -> list[dict[str, Any]]:
    payload = _gh_api_json(f"repos/{repository}/issues/{pr_number}/comments?per_page=100")
    return list(payload) if isinstance(payload, list) else []


def evaluate_diff_review_ack(
    *,
    reviews: list[dict[str, Any]],
    comments: list[dict[str, Any]],
    expected_head_sha: str,
    trusted_associations: frozenset[str] = frozenset({"OWNER", "MEMBER", "COLLABORATOR"}),
) -> bool:
    """Require an approval/maintainer ack explicitly bound to the current PR head SHA."""
    sha = expected_head_sha.strip()
    if not sha:
        return False
    for review in reviews:
        assoc = str(review.get("author_association") or "").upper()
        state = str(review.get("state") or "").upper()
        commit_id = str(review.get("commit_id") or "")
        body = str(review.get("body") or "")
        if assoc in trusted_associations and state == "APPROVED" and commit_id == sha:
            if "dq-diff-reviewed" in body or sha in body:
                return True
    for comment in comments:
        assoc = str(comment.get("author_association") or "").upper()
        body = str(comment.get("body") or "")
        if assoc in trusted_associations and "dq-diff-reviewed" in body and sha in body:
            return True
    return False


def evaluate_pr_open_for_build(
    pr: dict[str, Any],
    *,
    base_repo_id: str,
    expected_head_sha: str,
) -> BuildGateDecision:
    """Allow WIF/build/publish only for an open, unmerged, same-repo PR at exact head SHA."""
    pr_state = str(pr.get("state") or "").lower()
    merged = bool(pr.get("merged") or pr.get("merged_at"))
    head = pr.get("head") or {}
    head_sha = str(head.get("sha") or "")
    head_repo = head.get("repo") or {}
    head_repo_id = str(head_repo.get("id") or "")

    if head_repo_id != str(base_repo_id):
        return BuildGateDecision(
            should_proceed=False,
            reason="fork_pr_refused",
            pr_state=pr_state,
            merged=merged,
            head_sha=head_sha,
            head_repo_id=head_repo_id,
        )
    if merged or pr_state != "open":
        return BuildGateDecision(
            should_proceed=False,
            reason="pr_closed_or_merged",
            pr_state=pr_state,
            merged=merged,
            head_sha=head_sha,
            head_repo_id=head_repo_id,
        )
    if expected_head_sha and head_sha != expected_head_sha:
        return BuildGateDecision(
            should_proceed=False,
            reason="head_sha_superseded",
            pr_state=pr_state,
            merged=merged,
            head_sha=head_sha,
            head_repo_id=head_repo_id,
        )
    return BuildGateDecision(
        should_proceed=True,
        reason="open_same_repo_exact_head",
        pr_state=pr_state,
        merged=merged,
        head_sha=head_sha,
        head_repo_id=head_repo_id,
    )


def find_in_flight_same_pr_runs(
    workflow_runs: list[dict[str, Any]],
    *,
    pr_number: int,
    head_sha: str | None = None,
    exclude_run_id: int | None = None,
) -> list[int]:
    """Return active workflow run IDs belonging to the same PR (excluding self)."""
    active: list[int] = []
    for run in workflow_runs:
        run_id = int(run.get("id") or 0)
        if exclude_run_id is not None and run_id == exclude_run_id:
            continue
        status = str(run.get("status") or "").lower()
        if status not in IN_FLIGHT_STATUSES:
            continue
        prs = run.get("pull_requests") or []
        matches_pr = any(int(item.get("number") or -1) == pr_number for item in prs if isinstance(item, dict))
        matches_sha = bool(head_sha and str(run.get("head_sha") or "") == head_sha)
        if matches_pr or matches_sha:
            active.append(run_id)
    return sorted(set(active))


def evaluate_cleanup_after_build_wait(
    *,
    pr_number: int,
    base_repo_id: str,
    pr_fetcher: Callable[[], dict[str, Any]],
    runs_fetcher: Callable[[], list[dict[str, Any]]],
    exclude_run_id: int | None = None,
    timeout_seconds: float = DEFAULT_WAIT_TIMEOUT_SECONDS,
    poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> CleanupGateDecision:
    """Wait for same-PR builds to finish, then confirm the PR was not reopened."""
    pr_initial = pr_fetcher()
    head_sha = str((pr_initial.get("head") or {}).get("sha") or "")
    head_repo_id = str(((pr_initial.get("head") or {}).get("repo") or {}).get("id") or "")
    if head_repo_id != str(base_repo_id):
        return CleanupGateDecision(
            should_cleanup=False,
            reason="fork_pr_refused",
            pr_state=str(pr_initial.get("state") or "").lower(),
            merged=bool(pr_initial.get("merged") or pr_initial.get("merged_at")),
            awaited_run_ids=(),
        )
    if str(pr_initial.get("state") or "").lower() == "open":
        return CleanupGateDecision(
            should_cleanup=False,
            reason="pr_reopened_before_wait",
            pr_state="open",
            merged=bool(pr_initial.get("merged") or pr_initial.get("merged_at")),
            awaited_run_ids=(),
        )

    deadline = monotonic_fn() + max(timeout_seconds, 0.0)
    awaited: set[int] = set()
    while True:
        # Re-check PR state on every poll iteration so close -> reopen aborts waiting immediately.
        pr_now = pr_fetcher()
        if str(pr_now.get("state") or "").lower() == "open":
            return CleanupGateDecision(
                should_cleanup=False,
                reason="pr_reopened_during_wait",
                pr_state="open",
                merged=bool(pr_now.get("merged") or pr_now.get("merged_at")),
                awaited_run_ids=tuple(sorted(awaited)),
            )
        in_flight = find_in_flight_same_pr_runs(
            runs_fetcher(),
            pr_number=pr_number,
            head_sha=head_sha,
            exclude_run_id=exclude_run_id,
        )
        awaited.update(in_flight)
        if not in_flight:
            break
        if monotonic_fn() >= deadline:
            return CleanupGateDecision(
                should_cleanup=False,
                reason="same_pr_build_wait_timeout",
                pr_state=str(pr_now.get("state") or "").lower(),
                merged=bool(pr_now.get("merged") or pr_now.get("merged_at")),
                awaited_run_ids=tuple(sorted(awaited)),
            )
        sleep_fn(poll_interval_seconds)

    pr_final = pr_fetcher()
    final_state = str(pr_final.get("state") or "").lower()
    final_merged = bool(pr_final.get("merged") or pr_final.get("merged_at"))
    final_repo_id = str(((pr_final.get("head") or {}).get("repo") or {}).get("id") or "")
    if final_repo_id != str(base_repo_id):
        return CleanupGateDecision(
            should_cleanup=False,
            reason="fork_pr_refused",
            pr_state=final_state,
            merged=final_merged,
            awaited_run_ids=tuple(sorted(awaited)),
        )
    if final_state != "closed":
        return CleanupGateDecision(
            should_cleanup=False,
            reason="pr_reopened_before_delete",
            pr_state=final_state,
            merged=final_merged,
            awaited_run_ids=tuple(sorted(awaited)),
        )
    return CleanupGateDecision(
        should_cleanup=True,
        reason="closed_after_same_pr_builds_finished",
        pr_state=final_state,
        merged=final_merged,
        awaited_run_ids=tuple(sorted(awaited)),
    )


def _write_github_output(values: dict[str, str]) -> None:
    output_file = os.environ.get("GITHUB_OUTPUT")
    if not output_file:
        return
    with Path(output_file).open("a", encoding="utf-8", newline="\n") as stream:
        for key, value in values.items():
            stream.write(f"{key}={value}\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    check_build = subparsers.add_parser("check-pr-open")
    check_build.add_argument("--repository", required=True)
    check_build.add_argument("--pr-number", type=int, required=True)
    check_build.add_argument("--base-repo-id", required=True)
    check_build.add_argument("--expected-head-sha", default="")
    check_build.add_argument("--fail-on-skip", action="store_true")

    wait_cleanup = subparsers.add_parser("wait-cleanup-ready")
    wait_cleanup.add_argument("--repository", required=True)
    wait_cleanup.add_argument("--pr-number", type=int, required=True)
    wait_cleanup.add_argument("--base-repo-id", required=True)
    wait_cleanup.add_argument("--workflow-file", default="week9-dataops.yml")
    wait_cleanup.add_argument("--exclude-run-id", type=int, default=None)
    wait_cleanup.add_argument("--timeout-seconds", type=float, default=DEFAULT_WAIT_TIMEOUT_SECONDS)
    wait_cleanup.add_argument("--poll-seconds", type=float, default=DEFAULT_POLL_INTERVAL_SECONDS)

    diff_ack = subparsers.add_parser("check-diff-ack")
    diff_ack.add_argument("--repository", required=True)
    diff_ack.add_argument("--pr-number", type=int, required=True)
    diff_ack.add_argument("--expected-head-sha", required=True)

    args = parser.parse_args(argv)
    if args.command == "check-diff-ack":
        ack_valid = evaluate_diff_review_ack(
            reviews=fetch_pr_reviews(args.repository, args.pr_number),
            comments=fetch_pr_comments(args.repository, args.pr_number),
            expected_head_sha=args.expected_head_sha,
        )
        _write_github_output({"ack_valid": "true" if ack_valid else "false"})
        print(json.dumps({"ack_valid": ack_valid, "expected_head_sha": args.expected_head_sha}, sort_keys=True))
        return 0
    if args.command == "check-pr-open":
        pr = fetch_pull_request(args.repository, args.pr_number)
        decision = evaluate_pr_open_for_build(
            pr,
            base_repo_id=args.base_repo_id,
            expected_head_sha=args.expected_head_sha,
        )
        _write_github_output(
            {
                "should_proceed": "true" if decision.should_proceed else "false",
                "reason": decision.reason,
            }
        )
        print(json.dumps(decision.as_dict(), sort_keys=True))
        if not decision.should_proceed and args.fail_on_skip:
            return 1
        return 0

    cleanup_decision = evaluate_cleanup_after_build_wait(
        pr_number=args.pr_number,
        base_repo_id=args.base_repo_id,
        pr_fetcher=lambda: fetch_pull_request(args.repository, args.pr_number),
        runs_fetcher=lambda: fetch_workflow_runs(args.repository, args.workflow_file),
        exclude_run_id=args.exclude_run_id,
        timeout_seconds=args.timeout_seconds,
        poll_interval_seconds=args.poll_seconds,
    )
    _write_github_output(
        {
            "should_cleanup": "true" if cleanup_decision.should_cleanup else "false",
            "reason": cleanup_decision.reason,
        }
    )
    print(json.dumps(cleanup_decision.as_dict(), sort_keys=True))
    if not cleanup_decision.should_cleanup and cleanup_decision.reason == "same_pr_build_wait_timeout":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
