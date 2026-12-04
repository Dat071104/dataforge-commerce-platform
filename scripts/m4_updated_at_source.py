"""VM-only isolated PostgreSQL source and repeatable-read Parquet extraction."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from dataforge.incremental.updated_at import Cursor, SourceRow, rows_hash

SOURCE_ID = "dataforge-m4-payments-v1"
SOURCE_TIMESTAMP = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)


def main() -> None:
    import psycopg
    import pyarrow as pa  # type: ignore[import-untyped]
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["seed", "extract", "changes"])
    parser.add_argument("--input", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cursor", type=Path)
    args = parser.parse_args()
    # This fixed local-only source is deliberately unrelated to operational DSNs.
    with psycopg.connect(
        "host=127.0.0.1 port=5544 dbname=dataforge_m4_lab user=m4_lab",
        connect_timeout=15,
    ) as conn:
        if args.action == "seed":
            if args.input is None:
                parser.error("seed requires --input")
            manifest = json.loads((args.input / "_MANIFEST.json").read_text(encoding="utf-8"))
            if manifest["manifest_sha256"] != (
                "30a35e931d28403436c1d36bfdb4e4070ffabc1243724b1b97f64bafaa571299"
            ):
                raise ValueError("unapproved medium manifest")
            from dataforge.generator_v2.manifest import manifest_sha256
            if manifest_sha256(manifest) != manifest["manifest_sha256"]:
                raise ValueError("invalid input manifest identity")
            values: dict[str, tuple[object, ...]] = {}
            for record in manifest["files"]:
                if not record["path"].startswith("payments/"):
                    continue
                path = args.input / record["path"]
                if hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
                    raise ValueError("input file hash mismatch")
                with path.open(encoding="utf-8", newline="") as stream:
                    for row in csv.DictReader(stream):
                        value = (row["payment_id"], SOURCE_TIMESTAMP,
                                 date.fromisoformat(row["payment_date"]),
                                 Decimal(row["amount"]), row["status"], False)
                        key = row["payment_id"]
                        if key in values and values[key] != value:
                            raise ValueError("conflicting source duplicates")
                        values[key] = value
            conn.execute("CREATE SCHEMA m4_source")
            conn.execute("""CREATE TABLE m4_source.payments (
                pk text PRIMARY KEY, updated_at timestamptz NOT NULL,
                business_date date NOT NULL, amount numeric(18,2),
                status text, is_deleted boolean NOT NULL DEFAULT false)""")
            conn.execute("CREATE INDEX ON m4_source.payments (updated_at, pk)")
            with conn.cursor() as cur:
                cur.executemany("INSERT INTO m4_source.payments VALUES (%s,%s,%s,%s,%s,%s)",
                                [values[key] for key in sorted(values)])
            conn.commit()
            receipt = {"source_identity": SOURCE_ID, "seed_rows": len(values),
                       "manifest_identity": manifest["manifest_sha256"]}
            args.output.write_text(json.dumps(receipt, indent=2), encoding="utf-8")
            return
        if args.action == "changes":
            # Changed postimages and retained tombstone share a transaction.
            conn.execute("""UPDATE m4_source.payments SET amount=amount+1,
                updated_at=%s WHERE pk=(SELECT min(pk) FROM m4_source.payments)""",
                         (SOURCE_TIMESTAMP + timedelta(hours=1),))
            conn.execute("""UPDATE m4_source.payments SET is_deleted=true,
                updated_at=%s WHERE pk=(SELECT max(pk) FROM m4_source.payments)""",
                         (SOURCE_TIMESTAMP + timedelta(hours=1),))
            conn.commit()
            args.output.write_text(json.dumps({"committed": True}), encoding="utf-8")
            return
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cursor = None
        if args.cursor:
            saved = json.loads(args.cursor.read_text(encoding="utf-8"))
            cursor = Cursor(datetime.fromisoformat(saved["updated_at"]), saved["pk"])
        upper_record = conn.execute(
            "SELECT max(updated_at) FROM m4_source.payments").fetchone()
        if upper_record is None or not isinstance(upper_record[0], datetime):
            raise ValueError("source is empty; no stable upper bound")
        upper = upper_record[0]
        lower = cursor.updated_at - timedelta(days=1) if cursor else datetime.min.replace(
            tzinfo=timezone.utc)
        last_timestamp, last_key = lower, ""
        extracted: list[SourceRow] = []
        while True:
            records = conn.execute("""SELECT pk,updated_at,business_date,amount,status,is_deleted
                FROM m4_source.payments WHERE updated_at >= %s AND updated_at <= %s
                AND (updated_at,pk) > (%s,%s) ORDER BY updated_at,pk LIMIT 5000""",
                                   (lower, upper, last_timestamp, last_key)).fetchall()
            if not records:
                break
            extracted.extend(SourceRow(*record) for record in records)
            last_timestamp, last_key = records[-1][1], records[-1][0]
        complete = [SourceRow(*record) for record in conn.execute(
            "SELECT pk,updated_at,business_date,amount,status,is_deleted "
            "FROM m4_source.payments ORDER BY pk").fetchall()]
        schema = pa.schema([
            ("pk", pa.string()), ("updated_at", pa.timestamp("us", tz="UTC")),
            ("business_date", pa.date32()), ("amount", pa.decimal128(18, 2)),
            ("status", pa.string()), ("is_deleted", pa.bool_()),
        ])
        arrow_records = [{name: getattr(row, name) for name in schema.names} for row in extracted]
        args.output.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(arrow_records, schema=schema), args.output,
                       compression="snappy")
        receipt = {"source_identity": SOURCE_ID, "upper": upper.isoformat(),
                   "extraction_day": datetime.now(timezone.utc).date().isoformat(),
                   "lower": lower.isoformat(), "row_count": len(extracted),
                   "row_hash": rows_hash(extracted), "full_count": len(complete),
                   "full_hash": rows_hash(complete),
                   "parquet_sha256": hashlib.sha256(args.output.read_bytes()).hexdigest()}
        args.output.with_suffix(".json").write_text(json.dumps(receipt, indent=2),
                                                   encoding="utf-8")


if __name__ == "__main__":
    main()
