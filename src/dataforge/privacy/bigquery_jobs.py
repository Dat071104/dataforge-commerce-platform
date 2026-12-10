"""Fail-closed submission, cancellation, and billing settlement for M8 queries."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable

TERMINAL_SUCCESS = "TERMINAL_SUCCESS"
TERMINAL_ERROR = "TERMINAL_ERROR"
TERMINAL_UNKNOWN = "TERMINAL_UNKNOWN"
CANCEL_REQUESTED = "CANCEL_REQUESTED"
CANCEL_FAILED = "CANCEL_FAILED"
SUBMISSION_PENDING = "SUBMISSION_PENDING"
JOB_RUNNING = "JOB_RUNNING"
BILLING_PENDING = "BILLING_PENDING"

# How a terminal job's billed bytes were established (private ledger / event journal only).
BILLING_REPORTED = "reported_total_bytes_billed"
BILLING_ERROR_NO_STATISTIC = "error_without_billing_statistic"
BILLING_SUBMISSION_REJECTED = "submission_rejected_no_job"

# A DONE job that returned an error and processed no bytes is not billed, but the API omits
# totalBytesBilled for it (observed live for a validation failure). A job that processed data,
# or that we asked to cancel, is never settled this way.
_UNBILLED_ERROR_REASON_BLOCKLIST = {"stopped", "backenderror", "internalerror"}
# The client received a definitive HTTP rejection, so no job can exist for the submitted ID.
_DEFINITIVE_SUBMIT_REJECTIONS = {
    "BadRequest",
    "Forbidden",
    "Unauthorized",
    "InvalidArgument",
    "PermissionDenied",
    "Unauthenticated",
}


@dataclass(frozen=True)
class QuerySettlement:
    """Terminal outcome or explicit unresolved reservation for one exact job ID."""

    job_id: str
    status: str
    job: Any | None
    rows: tuple[Any, ...]
    billed_bytes: int | None
    reserved_bytes: int
    cancellation_requested: bool
    cancel_error_class: str | None
    submit_error_class: str | None
    query_error_class: str | None
    billing_basis: str | None = None

    @property
    def terminal(self) -> bool:
        return self.status in {TERMINAL_SUCCESS, TERMINAL_ERROR}


def _job_state(job: Any | None) -> str:
    return str(getattr(job, "state", "") or "").upper()


def _final_billed_bytes(job: Any | None) -> int | None:
    value = getattr(job, "total_bytes_billed", None) if job is not None else None
    if value is None or isinstance(value, bool):
        return None
    try:
        billed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return billed if billed >= 0 else None


def _not_found(exc: Exception) -> bool:
    return type(exc).__name__ in {"NotFound", "NotFoundError"}


def _error_reason(job: Any | None) -> str:
    error = getattr(job, "error_result", None) if job is not None else None
    if isinstance(error, dict):
        return str(error.get("reason") or "").lower()
    return ""


def _processed_bytes_state(job: Any | None) -> int | None:
    """Return processed bytes, 0 if the API reports none, or None if the value is unusable."""
    value = getattr(job, "total_bytes_processed", None) if job is not None else None
    if value is None:
        return 0
    if isinstance(value, bool):
        return None
    try:
        processed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return processed if processed >= 0 else None


def settled_billing(job: Any | None, *, cancellation_requested: bool = False) -> tuple[int | None, str | None]:
    """Return `(billed_bytes, basis)` for a DONE job, or `(None, None)` if it cannot be proven.

    Reported billing always wins. The only inferred case is a DONE job whose `error_result` is
    set, that processed no bytes and that we did not ask to cancel: BigQuery does not charge for
    a query that returns an error and the API then omits `totalBytesBilled`, so it settles at
    zero. Every other DONE job without billing stays unresolved and keeps its reservation.
    """
    if _job_state(job) != "DONE":
        return None, None
    reported = _final_billed_bytes(job)
    if reported is not None:
        return reported, BILLING_REPORTED
    if not getattr(job, "error_result", None) or cancellation_requested:
        return None, None
    if _processed_bytes_state(job) != 0 or _error_reason(job) in _UNBILLED_ERROR_REASON_BLOCKLIST:
        return None, None
    return 0, BILLING_ERROR_NO_STATISTIC


def settle_m8_query(
    client: Any,
    *,
    sql: str,
    job_config: Any,
    job_id: str,
    location: str,
    result_timeout_seconds: int,
    reserved_bytes: int,
    drain_timeout_seconds: float = 60,
    poll_interval_seconds: float = 1,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    on_status: Callable[..., None] | None = None,
) -> QuerySettlement:
    """Submit once, recover lost responses by exact ID, and settle only terminal billing.

    A truthy `cancel_job` return is treated only as a request acknowledgement. The exact
    job is reloaded until it reaches DONE with final billing metadata, or the bounded
    drain expires and the caller must retain the byte reservation and stop.
    """
    if not job_id or reserved_bytes < 0 or drain_timeout_seconds <= 0 or poll_interval_seconds <= 0:
        raise ValueError("M8 query settlement requires a job ID and positive bounded timing")

    rows: tuple[Any, ...] = ()
    submit_error_class: str | None = None
    query_error_class: str | None = None
    cancel_error_class: str | None = None
    cancellation_requested = False
    cancellation_attempted = False
    definitive_rejection = False
    job: Any | None = None

    def emit(
        status: str,
        current_job: Any | None,
        billed: int | None = None,
        basis: str | None = None,
    ) -> None:
        if on_status is not None:
            on_status(
                status=status,
                job=current_job,
                job_id=job_id,
                billed_bytes=billed,
                reserved_bytes=0 if status in {TERMINAL_SUCCESS, TERMINAL_ERROR} else reserved_bytes,
                cancellation_requested=cancellation_requested,
                cancellation_attempted=cancellation_attempted,
                cancel_error_class=cancel_error_class,
                submit_error_class=submit_error_class,
                query_error_class=query_error_class,
                billing_basis=basis,
            )

    def unknown(current_job: Any | None) -> QuerySettlement:
        emit(TERMINAL_UNKNOWN, current_job)
        return QuerySettlement(
            job_id=job_id,
            status=TERMINAL_UNKNOWN,
            job=current_job,
            rows=rows,
            billed_bytes=None,
            reserved_bytes=reserved_bytes,
            cancellation_requested=cancellation_requested,
            cancel_error_class=cancel_error_class,
            submit_error_class=submit_error_class,
            query_error_class=query_error_class,
        )

    emit(SUBMISSION_PENDING, None)
    try:
        job = client.query(
            sql,
            job_config=job_config,
            job_id=job_id,
            location=location,
            job_retry=None,
        )
    except Exception as exc:
        # The submit response may have been lost after BigQuery accepted the exact ID.
        submit_error_class = type(exc).__name__
        definitive_rejection = submit_error_class in _DEFINITIVE_SUBMIT_REJECTIONS

    submission_deadline = monotonic_fn() + drain_timeout_seconds
    lookup_failed = False
    if job is None:
        while monotonic_fn() < submission_deadline:
            try:
                job = client.get_job(job_id, location=location)
                break
            except Exception as exc:
                if not _not_found(exc):
                    submit_error_class = type(exc).__name__
                    lookup_failed = True
                sleep_fn(min(poll_interval_seconds, max(0, submission_deadline - monotonic_fn())))
        if job is None:
            if definitive_rejection and not lookup_failed:
                # An HTTP rejection plus a clean NotFound for the exact ID proves no job exists.
                emit(TERMINAL_ERROR, None, 0, BILLING_SUBMISSION_REJECTED)
                return QuerySettlement(
                    job_id=job_id,
                    status=TERMINAL_ERROR,
                    job=None,
                    rows=rows,
                    billed_bytes=0,
                    reserved_bytes=0,
                    cancellation_requested=False,
                    cancel_error_class=None,
                    submit_error_class=submit_error_class,
                    query_error_class=None,
                    billing_basis=BILLING_SUBMISSION_REJECTED,
                )
            return unknown(None)

    emit(BILLING_PENDING if _job_state(job) == "DONE" else JOB_RUNNING, job)
    try:
        raw_rows = job.result(timeout=result_timeout_seconds)
        rows = tuple(raw_rows) if raw_rows is not None else ()
    except Exception as exc:
        query_error_class = type(exc).__name__
        # Reload before deciding to cancel; never infer terminal state from local Job.done().
        try:
            job = client.get_job(job_id, location=location)
        except Exception:
            job = None
        if _job_state(job) != "DONE":
            cancellation_attempted = True
            try:
                cancel_result = client.cancel_job(job_id, location=location)
                cancellation_requested = cancel_result is not False
                if not cancellation_requested:
                    cancel_error_class = "CancelRejected"
            except Exception as cancel_exc:
                cancel_error_class = type(cancel_exc).__name__
            emit(CANCEL_REQUESTED if cancellation_requested else CANCEL_FAILED, job)

    deadline = monotonic_fn() + drain_timeout_seconds
    while True:
        try:
            latest = client.get_job(job_id, location=location)
            job = latest
        except Exception as exc:
            if not _not_found(exc):
                query_error_class = query_error_class or type(exc).__name__
            latest = None

        if _job_state(latest) == "DONE":
            billed, basis = settled_billing(latest, cancellation_requested=cancellation_requested)
            if billed is not None:
                has_error = bool(getattr(latest, "error_result", None))
                status = TERMINAL_ERROR if has_error else TERMINAL_SUCCESS
                emit(status, latest, billed, basis)
                if status == TERMINAL_SUCCESS and not rows and query_error_class:
                    try:
                        recovered_rows = latest.result(timeout=max(1, int(drain_timeout_seconds)))
                        rows = tuple(recovered_rows) if recovered_rows is not None else ()
                    except Exception:
                        # Terminal success and billing are proven; row-result retrieval is
                        # left to the caller, which must fail closed if its result is needed.
                        pass
                return QuerySettlement(
                    job_id=job_id,
                    status=status,
                    job=latest,
                    rows=rows,
                    billed_bytes=billed,
                    reserved_bytes=0,
                    cancellation_requested=cancellation_requested,
                    cancel_error_class=cancel_error_class,
                    submit_error_class=submit_error_class,
                    query_error_class=query_error_class,
                    billing_basis=basis,
                )

        if monotonic_fn() >= deadline:
            return unknown(latest)
        if _job_state(latest) == "DONE" and settled_billing(
            latest, cancellation_requested=cancellation_requested
        ) == (None, None):
            emit(BILLING_PENDING, latest)
        sleep_fn(min(poll_interval_seconds, max(0, deadline - monotonic_fn())))


def reconcile_m8_job(
    client: Any,
    *,
    job_id: str,
    location: str,
    reserved_bytes: int,
    cancellation_requested: bool = False,
    drain_timeout_seconds: float = 60,
    poll_interval_seconds: float = 1,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    on_status: Callable[..., None] | None = None,
) -> QuerySettlement:
    """Reconcile an already-recorded job ID without resubmitting or mutating it."""
    if not job_id or reserved_bytes <= 0 or drain_timeout_seconds <= 0 or poll_interval_seconds <= 0:
        raise ValueError("M8 reconciliation requires an exact job ID and outstanding reservation")
    deadline = monotonic_fn() + drain_timeout_seconds
    latest: Any | None = None

    def emit(status: str, billed: int | None = None, basis: str | None = None) -> None:
        if on_status is not None:
            on_status(
                status=status,
                job=latest,
                job_id=job_id,
                billed_bytes=billed,
                reserved_bytes=0 if status in {TERMINAL_SUCCESS, TERMINAL_ERROR} else reserved_bytes,
                cancellation_requested=cancellation_requested,
                cancel_error_class=None,
                submit_error_class=None,
                query_error_class=None,
                billing_basis=basis,
            )

    while True:
        try:
            latest = client.get_job(job_id, location=location)
        except Exception:
            latest = None
        if _job_state(latest) == "DONE":
            billed, basis = settled_billing(latest, cancellation_requested=cancellation_requested)
            if billed is not None:
                status = TERMINAL_ERROR if getattr(latest, "error_result", None) else TERMINAL_SUCCESS
                emit(status, billed, basis)
                return QuerySettlement(
                    job_id=job_id,
                    status=status,
                    job=latest,
                    rows=(),
                    billed_bytes=billed,
                    reserved_bytes=0,
                    cancellation_requested=cancellation_requested,
                    cancel_error_class=None,
                    submit_error_class=None,
                    query_error_class=None,
                    billing_basis=basis,
                )
            emit(BILLING_PENDING)
        else:
            emit(CANCEL_REQUESTED if cancellation_requested else JOB_RUNNING)
        if monotonic_fn() >= deadline:
            emit(TERMINAL_UNKNOWN)
            return QuerySettlement(
                job_id=job_id,
                status=TERMINAL_UNKNOWN,
                job=latest,
                rows=(),
                billed_bytes=None,
                reserved_bytes=reserved_bytes,
                cancellation_requested=cancellation_requested,
                cancel_error_class=None,
                submit_error_class=None,
                query_error_class=None,
            )
        sleep_fn(min(poll_interval_seconds, max(0, deadline - monotonic_fn())))
