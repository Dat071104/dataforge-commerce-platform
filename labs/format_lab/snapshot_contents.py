"""Recover tiny actual historical/current rows without repeating large writes."""

from __future__ import annotations

import argparse
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capabilities", type=Path, required=True)
    args = parser.parse_args()
    report = json.loads((args.capabilities / "capability_receipt.json").read_text())
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("m4-snapshot-content-control")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", ",".join(str(p) for p in sorted(Path("/opt/m4/jars").glob("*.jar"))))
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", str(args.capabilities / "warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    out = {}
    for fmt in ["delta", "iceberg"]:
        before_id = report["formats"][fmt]["native_time_travel"]["before_id"]
        if fmt == "delta":
            identity = str(args.capabilities / "delta")
            old = spark.read.format(fmt).option("versionAsOf", before_id).load(identity)
            latest = spark.read.format(fmt).load(identity)
        else:
            identity = "local.edges.edge_iceberg"
            old = spark.read.format(fmt).option("snapshot-id", str(before_id)).load(identity)
            latest = spark.table(identity)
        historical = [r.asDict() for r in old.where("id IN (0,1,256)").orderBy("id").collect()]
        current = [r.asDict() for r in latest.where("id IN (0,1,256)").orderBy("id").collect()]
        if [r["id"] for r in historical] != [0, 1] or [r["id"] for r in current] != [0, 1, 256]:
            raise ValueError("historical/current key controls failed")
        for rows in [historical, current]:
            if rows[0]["amount"] is not None or rows[1]["amount"] != Decimal("12345.67"):
                raise ValueError("old null/decimal values changed")
        if (
            current[2]["amount"] != Decimal("0.00")
            or current[2]["added"] != "new"
            or current[2]["business_date"] != date(2024, 1, 2)
        ):
            raise ValueError("new-row postimage mismatch")
        out[fmt] = {
            "historical_id": before_id,
            "historical_rows": historical,
            "current_rows": current,
            "fixture": "tiny synthetic edge fixture, not original payment records",
        }
    (args.capabilities / "snapshot_contents.json").write_text(
        json.dumps(out, indent=2, default=str), encoding="utf-8"
    )
    spark.stop()


if __name__ == "__main__":
    main()
