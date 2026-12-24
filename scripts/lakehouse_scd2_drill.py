#!/usr/bin/env python3
"""Live SCD2 lifecycle drill: Kafka inject, Spark Delta verify, and BigQuery dim_customer verify."""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from dataforge.lakehouse.config import LakehouseConfig, LakehouseConfigError  # noqa: E402
from dataforge.lakehouse.dlq import CUSTOMERS_TOPIC  # noqa: E402

LIFE_CUSTOMER_ID = "lakehouse-scd2-life-001"
DEL_CUSTOMER_ID = "lakehouse-scd2-del-001"
DEFAULT_BROKERS = "127.0.0.1:19093"
DEFAULT_MAX_BYTES_BILLED = 1073741824

LATE_EVENT_DATE = "2025-02-15"
EXPECTED_LIFE_VERSIONS: tuple[tuple[str, str, str | None, bool, bool], ...] = (
    ("Regular", "2025-02-01", "2025-02-10", False, False),
    ("VIP", "2025-02-10", "2025-02-20", False, False),
    ("Premium", "2025-02-20", "2025-03-01", False, False),
    ("Premium", "2025-03-01", "2025-03-10", False, True),
    ("VIP", "2025-03-10", None, True, False),
)
EXPECTED_DEL_VERSIONS: tuple[tuple[str, str, str | None, bool, bool], ...] = (
    ("Regular", "2025-02-05", "2025-02-15", False, False),
    ("Regular", "2025-02-15", None, True, True),
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _utc_date_ms(iso_date: str) -> int:
    parsed = datetime.fromisoformat(f"{iso_date}T00:00:00+00:00")
    return int(parsed.timestamp() * 1000)


def _ms_to_iso_date(value: int | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc).date().isoformat()


def _date_to_iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _message_id(topic: str, partition: int, offset: int) -> str:
    return hashlib.sha256(f"{topic}:{partition}:{offset}".encode("utf-8")).hexdigest()


def build_lifecycle_events(*, base_lsn: int) -> list[dict[str, Any]]:
    """Build deterministic day-stepped lifecycle + late out-of-order CDC envelopes."""
    life_signup = "2025-01-01"
    del_signup = "2025-01-05"

    def _image(
        customer_id: str, segment: str, province_id: str, signup_date: str
    ) -> dict[str, str]:
        return {
            "customer_id": customer_id,
            "segment": segment,
            "province_id": province_id,
            "signup_date": signup_date,
        }

    specs: list[dict[str, Any]] = [
        {
            "label": "life_insert_regular",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "c",
            "before": None,
            "after": _image(LIFE_CUSTOMER_ID, "Regular", "province-01", life_signup),
            "event_date": "2025-02-01",
            "lsn": base_lsn + 100,
            "is_late": False,
        },
        {
            "label": "life_update_vip",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "u",
            "before": _image(LIFE_CUSTOMER_ID, "Regular", "province-01", life_signup),
            "after": _image(LIFE_CUSTOMER_ID, "VIP", "province-01", life_signup),
            "event_date": "2025-02-10",
            "lsn": base_lsn + 200,
            "is_late": False,
        },
        {
            "label": "life_update_premium",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "u",
            "before": _image(LIFE_CUSTOMER_ID, "VIP", "province-01", life_signup),
            "after": _image(LIFE_CUSTOMER_ID, "Premium", "province-01", life_signup),
            "event_date": "2025-02-20",
            "lsn": base_lsn + 300,
            "is_late": False,
        },
        {
            "label": "life_delete",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "d",
            "before": _image(LIFE_CUSTOMER_ID, "Premium", "province-01", life_signup),
            "after": None,
            "event_date": "2025-03-01",
            "lsn": base_lsn + 400,
            "is_late": False,
        },
        {
            "label": "life_reinsert_vip",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "c",
            "before": None,
            "after": _image(LIFE_CUSTOMER_ID, "VIP", "province-01", life_signup),
            "event_date": "2025-03-10",
            "lsn": base_lsn + 500,
            "is_late": False,
        },
        {
            "label": "del_insert_regular",
            "customer_id": DEL_CUSTOMER_ID,
            "op": "c",
            "before": None,
            "after": _image(DEL_CUSTOMER_ID, "Regular", "province-02", del_signup),
            "event_date": "2025-02-05",
            "lsn": base_lsn + 600,
            "is_late": False,
        },
        {
            "label": "del_delete",
            "customer_id": DEL_CUSTOMER_ID,
            "op": "d",
            "before": _image(DEL_CUSTOMER_ID, "Regular", "province-02", del_signup),
            "after": None,
            "event_date": "2025-02-15",
            "lsn": base_lsn + 700,
            "is_late": False,
        },
        {
            "label": "life_late_out_of_order",
            "customer_id": LIFE_CUSTOMER_ID,
            "op": "u",
            "before": _image(LIFE_CUSTOMER_ID, "VIP", "province-01", life_signup),
            "after": _image(LIFE_CUSTOMER_ID, "Regular", "province-01", life_signup),
            "event_date": LATE_EVENT_DATE,
            "lsn": base_lsn + 800,
            "is_late": True,
        },
    ]

    records: list[dict[str, Any]] = []
    for item in specs:
        ts_ms = _utc_date_ms(item["event_date"])
        records.append(
            {
                "label": item["label"],
                "customer_id": item["customer_id"],
                "event_date": item["event_date"],
                "lsn": int(item["lsn"]),
                "is_late": bool(item["is_late"]),
                "key": {"customer_id": item["customer_id"]},
                "value": {
                    "op": item["op"],
                    "before": item["before"],
                    "after": item["after"],
                    "source": {"lsn": int(item["lsn"]), "ts_ms": ts_ms},
                    "transaction": {"total_order": 1},
                },
            }
        )
    return records


def _load_config(args: argparse.Namespace) -> LakehouseConfig:
    config = LakehouseConfig.from_env()
    overrides: dict[str, Any] = {}
    if getattr(args, "bucket", None):
        overrides["bucket"] = args.bucket.strip()
    if getattr(args, "project_id", None):
        overrides["project_id"] = args.project_id.strip()
    if overrides:
        config = dataclasses.replace(config, **overrides)
    return config


def _cmd_inject(args: argparse.Namespace) -> dict[str, Any]:
    from kafka import KafkaProducer

    base_lsn = args.base_lsn if args.base_lsn is not None else int(time.time() * 1000) * 10
    events = build_lifecycle_events(base_lsn=base_lsn)

    producer = KafkaProducer(bootstrap_servers=[args.brokers], request_timeout_ms=15000)
    injected: list[dict[str, Any]] = []
    late_message_id: str | None = None
    try:
        for event in events:
            key_bytes = json.dumps(
                event["key"], sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
            value_bytes = json.dumps(
                event["value"], sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
            metadata = producer.send(args.topic, key=key_bytes, value=value_bytes).get(timeout=15)
            msg_id = _message_id(metadata.topic, int(metadata.partition), int(metadata.offset))
            if event["is_late"]:
                late_message_id = msg_id
            injected.append(
                {
                    "label": event["label"],
                    "customer_id": event["customer_id"],
                    "event_date": event["event_date"],
                    "lsn": event["lsn"],
                    "is_late": event["is_late"],
                    "topic": metadata.topic,
                    "partition": int(metadata.partition),
                    "offset": int(metadata.offset),
                    "message_id": msg_id,
                }
            )
        producer.flush(timeout=15)
    finally:
        producer.close()

    return {
        "command": "inject",
        "generated_at_utc": _utc_now_iso(),
        "brokers": args.brokers,
        "topic": args.topic,
        "base_lsn": base_lsn,
        "late_message_id": late_message_id,
        "injected_events": injected,
        "passed": len(injected) == len(events) and late_message_id is not None,
    }


def _extract_late_message_id(args: argparse.Namespace) -> str | None:
    if args.late_message_id:
        return str(args.late_message_id).strip()
    if args.injection_receipt is not None:
        payload = json.loads(args.injection_receipt.read_text(encoding="utf-8"))
        if payload.get("late_message_id"):
            return str(payload["late_message_id"])
        for item in payload.get("injected_events", []):
            if item.get("is_late") and item.get("message_id"):
                return str(item["message_id"])
    return None


def _cmd_verify_spark(args: argparse.Namespace) -> dict[str, Any]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from dataforge.lakehouse.stream import build_spark

    config = _load_config(args)
    expected_late_id = _extract_late_message_id(args)
    spark = build_spark(config)
    try:
        if not DeltaTable.isDeltaTable(spark, config.customer_scd2_path):
            raise RuntimeError(f"SCD2 Delta table does not exist: {config.customer_scd2_path}")
        scd2_rows = (
            spark.read.format("delta")
            .load(config.customer_scd2_path)
            .filter(F.col("customer_id").isin([LIFE_CUSTOMER_ID, DEL_CUSTOMER_ID]))
            .orderBy("customer_id", "valid_from")
            .collect()
        )

        life_rows = [
            (
                str(r["segment"]),
                _ms_to_iso_date(r["valid_from"]),
                _ms_to_iso_date(r["valid_to"]),
                bool(r["is_current"]),
                bool(r["is_deleted"]),
            )
            for r in scd2_rows
            if r["customer_id"] == LIFE_CUSTOMER_ID
        ]
        del_rows = [
            (
                str(r["segment"]),
                _ms_to_iso_date(r["valid_from"]),
                _ms_to_iso_date(r["valid_to"]),
                bool(r["is_current"]),
                bool(r["is_deleted"]),
            )
            for r in scd2_rows
            if r["customer_id"] == DEL_CUSTOMER_ID
        ]

        quarantine_rows: list[dict[str, Any]] = []
        if DeltaTable.isDeltaTable(spark, config.quarantine_path):
            q_df = spark.read.format("delta").load(config.quarantine_path)
            if expected_late_id:
                q_df = q_df.filter(F.col("message_id") == F.lit(expected_late_id))
            else:
                q_df = q_df.filter(F.col("error_class") == F.lit("OutOfOrderEventError"))
            quarantine_rows = [row.asDict(recursive=True) for row in q_df.collect()]
    finally:
        spark.stop()

    life_non_deleted = [row for row in life_rows if not row[4]]
    life_tombstones = [row for row in life_rows if row[4]]
    life_contiguous = all(
        prior[2] == following[1] for prior, following in zip(life_rows, life_rows[1:])
    )
    late_absent_from_scd2 = all(row[1] != LATE_EVENT_DATE for row in life_rows)

    quarantine_matched = any(
        row.get("error_class") == "OutOfOrderEventError"
        and row.get("replay_applied") is False
        and (expected_late_id is None or row.get("message_id") == expected_late_id)
        for row in quarantine_rows
    )

    checks = {
        "life_has_exact_5_versions": tuple(life_rows) == EXPECTED_LIFE_VERSIONS,
        "life_has_4_non_deleted_and_1_closed_tombstone": (
            len(life_non_deleted) == 4
            and len(life_tombstones) == 1
            and life_tombstones[0][3] is False
        ),
        "life_intervals_strictly_contiguous": len(life_rows) == 5 and life_contiguous,
        "life_late_event_absent_from_scd2": late_absent_from_scd2,
        "del_has_exact_2_versions": tuple(del_rows) == EXPECTED_DEL_VERSIONS,
        "late_event_quarantined_out_of_order": quarantine_matched,
    }
    return {
        "command": "verify-spark",
        "generated_at_utc": _utc_now_iso(),
        "customer_scd2_path": config.customer_scd2_path,
        "quarantine_path": config.quarantine_path,
        "expected_late_message_id": expected_late_id,
        "observed_life_versions": [list(row) for row in life_rows],
        "observed_del_versions": [list(row) for row in del_rows],
        "matched_quarantine_records": [
            {
                "message_id": row.get("message_id"),
                "error_class": row.get("error_class"),
                "replay_applied": row.get("replay_applied"),
            }
            for row in quarantine_rows
        ],
        "checks": checks,
        "passed": all(checks.values()),
    }


def _cmd_verify_bigquery(args: argparse.Namespace) -> dict[str, Any]:
    from google.cloud import bigquery

    project_id = (
        args.project_id
        or os.environ.get("DATAFORGE_LAKEHOUSE_PROJECT_ID", "").strip()
        or os.environ.get("DBT_DATAFORGE_PROJECT_ID", "").strip()
        or os.environ.get("GCP_PROJECT_ID", "").strip()
    )
    if not project_id:
        raise ValueError(
            "Provide --project-id or set DATAFORGE_LAKEHOUSE_PROJECT_ID / DBT_DATAFORGE_PROJECT_ID"
        )
    region = args.region or os.environ.get("DATAFORGE_LAKEHOUSE_REGION", "us-central1").strip()
    dataset = args.dataset.strip()
    table_ref = f"{project_id}.{dataset}.dim_customer"

    client = bigquery.Client(project=project_id, location=region)
    sql = f"""
    SELECT
        customer_id,
        segment,
        province_id,
        signup_date,
        valid_from,
        valid_to,
        is_current,
        version_seq,
        is_inferred,
        is_unknown
    FROM `{table_ref}`
    WHERE customer_id IN UNNEST(@customer_ids)
    ORDER BY customer_id, valid_from
    """
    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=args.max_bytes_billed,
        query_parameters=[
            bigquery.ArrayQueryParameter(
                "customer_ids", "STRING", [LIFE_CUSTOMER_ID, DEL_CUSTOMER_ID]
            )
        ],
    )
    job = client.query(sql, job_config=job_config, location=region)
    rows = [dict(row.items()) for row in job.result()]

    life_rows = [
        (
            str(r["segment"]),
            _date_to_iso(r["valid_from"]),
            _date_to_iso(r["valid_to"]),
            bool(r["is_current"]),
        )
        for r in rows
        if r["customer_id"] == LIFE_CUSTOMER_ID
    ]
    del_rows = [
        (
            str(r["segment"]),
            _date_to_iso(r["valid_from"]),
            _date_to_iso(r["valid_to"]),
            bool(r["is_current"]),
        )
        for r in rows
        if r["customer_id"] == DEL_CUSTOMER_ID
    ]

    expected_life_bq = tuple(
        (seg, vf, vt, curr) for seg, vf, vt, curr, deleted in EXPECTED_LIFE_VERSIONS if not deleted
    )
    expected_del_bq = tuple(
        (seg, vf, vt, curr) for seg, vf, vt, curr, deleted in EXPECTED_DEL_VERSIONS if not deleted
    )

    life_open = [r for r in life_rows if r[3] and r[2] is None]
    life_non_overlapping = all(
        prior[2] is not None and following[1] is not None and prior[2] <= following[1]
        for prior, following in zip(life_rows, life_rows[1:])
    )
    life_pre_delete_contiguous = (
        len(life_rows) >= 3
        and life_rows[0][2] == life_rows[1][1]
        and life_rows[1][2] == life_rows[2][1]
    )
    late_absent = all(r[1] != LATE_EVENT_DATE for r in life_rows)

    checks = {
        "life_has_exact_4_non_deleted_versions": tuple(life_rows) == expected_life_bq,
        "life_has_1_open_vip_from_2025_03_10": (
            len(life_open) == 1 and life_open[0] == ("VIP", "2025-03-10", None, True)
        ),
        "life_intervals_non_overlapping_and_pre_delete_contiguous": (
            life_non_overlapping and life_pre_delete_contiguous
        ),
        "life_late_event_absent_from_dim_customer": late_absent,
        "del_has_1_closed_version_and_0_open_rows": (
            tuple(del_rows) == expected_del_bq and all(not r[3] for r in del_rows)
        ),
    }
    return {
        "command": "verify-bigquery",
        "generated_at_utc": _utc_now_iso(),
        "table_ref": table_ref,
        "job_id": job.job_id,
        "total_bytes_processed": int(job.total_bytes_processed or 0),
        "total_bytes_billed": int(job.total_bytes_billed or 0),
        "maximum_bytes_billed": args.max_bytes_billed,
        "observed_life_rows": [list(row) for row in life_rows],
        "observed_del_rows": [list(row) for row in del_rows],
        "checks": checks,
        "passed": all(checks.values()),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    inject = subparsers.add_parser("inject", help="inject deterministic SCD2 lifecycle + late event")
    inject.add_argument("--brokers", default=DEFAULT_BROKERS)
    inject.add_argument("--topic", default=CUSTOMERS_TOPIC)
    inject.add_argument("--base-lsn", type=int, default=None)
    inject.add_argument("--receipt", type=Path, default=None)

    verify_spark = subparsers.add_parser(
        "verify-spark", help="verify Delta Silver SCD2 versions and DLQ quarantine in Spark"
    )
    verify_spark.add_argument("--bucket", default=None)
    verify_spark.add_argument("--project-id", default=None)
    verify_spark.add_argument("--injection-receipt", type=Path, default=None)
    verify_spark.add_argument("--late-message-id", default=None)
    verify_spark.add_argument("--receipt", type=Path, default=None)

    verify_bq = subparsers.add_parser(
        "verify-bigquery", help="verify Gold lakehouse_analytics.dim_customer in BigQuery"
    )
    verify_bq.add_argument("--project-id", default=None)
    verify_bq.add_argument("--region", default="us-central1")
    verify_bq.add_argument("--dataset", default="lakehouse_analytics")
    verify_bq.add_argument(
        "--max-bytes-billed",
        type=int,
        default=int(os.environ.get("MAX_BYTES_BILLED", str(DEFAULT_MAX_BYTES_BILLED))),
    )
    verify_bq.add_argument("--receipt", type=Path, default=None)

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        if args.command == "inject":
            receipt = _cmd_inject(args)
        elif args.command == "verify-spark":
            receipt = _cmd_verify_spark(args)
        else:
            receipt = _cmd_verify_bigquery(args)
    except (LakehouseConfigError, ValueError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(
            json.dumps(receipt, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    print(json.dumps(receipt, sort_keys=True))
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
