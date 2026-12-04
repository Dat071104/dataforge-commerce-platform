"""Prove Iceberg column-ID rename and explicitly expose old-reader impact."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capabilities", type=Path, required=True)
    args = parser.parse_args()
    warehouse = args.capabilities / "warehouse"
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("m4-iceberg-rename")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", ",".join(str(p) for p in sorted(Path("/opt/m4/jars").glob("*.jar"))))
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", str(warehouse))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    identity = "local.edges.edge_iceberg"
    metadata = warehouse / "edges" / "edge_iceberg" / "metadata"

    def field_id(name):
        version = int((metadata / "version-hint.text").read_text())
        document = json.loads((metadata / f"v{version}.metadata.json").read_text())
        schema = next(
            s for s in document["schemas"] if s["schema-id"] == document["current-schema-id"]
        )
        return next(f["id"] for f in schema["fields"] if f["name"] == name)

    def control(frame):
        text = F.to_json(
            F.struct("id", "amount", "business_date", "note", "added"),
            options={"ignoreNullFields": "false"},
        )
        row = (
            frame.select(F.sha2(text, 256).alias("h"))
            .agg(
                F.count("*").alias("n"),
                F.sha2(F.concat_ws("", F.sort_array(F.collect_list("h"))), 256).alias("hash"),
            )
            .first()
        )
        return {"rows": row.n, "hash": row.hash}

    before_id = field_id("note")
    before = control(spark.table(identity))
    files_before = sorted(
        row.file_path for row in spark.sql(f"SELECT file_path FROM {identity}.files").collect()
    )
    spark.sql(f"ALTER TABLE {identity} RENAME COLUMN note TO comment")
    after_id = field_id("comment")
    adapted = spark.table(identity).select(
        "id", "amount", "business_date", F.col("comment").alias("note"), "added"
    )
    if after_id != before_id or control(adapted) != before:
        raise ValueError("column-ID rename changed data identity or values")
    files_after = sorted(
        row.file_path for row in spark.sql(f"SELECT file_path FROM {identity}.files").collect()
    )
    if files_before != files_after:
        raise ValueError("metadata-only rename rewrote data files")
    old_name_rejected = False
    try:
        spark.table(identity).select("note").count()
    except AnalysisException:
        old_name_rejected = True
    if not old_name_rejected:
        raise ValueError("old-reader rename impact was not observed")
    spark.sql(f"ALTER TABLE {identity} RENAME COLUMN comment TO note")
    if control(spark.table(identity)) != before:
        raise ValueError("restored-name control failed")
    receipt = {
        "before_field_id": before_id,
        "renamed_field_id": after_id,
        "same_data_files": True,
        "control": before,
        "old_name_reader_rejected": True,
        "adapted_reader_preserves_values": True,
        "original_name_restored": True,
    }
    (args.capabilities / "iceberg_rename_receipt.json").write_text(
        json.dumps(receipt, indent=2), encoding="utf-8"
    )
    spark.stop()


if __name__ == "__main__":
    main()
