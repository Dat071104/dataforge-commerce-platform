"""Typed edge controls, additive evolution, snapshots and non-vacuum compaction."""

from __future__ import annotations

import argparse
import json
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("dataforge-m4-capabilities")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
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
        .config("spark.sql.catalog.local.warehouse", str(args.output / "warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.edges")
    schema = T.StructType(
        [
            T.StructField("id", T.IntegerType()),
            T.StructField("amount", T.DecimalType(18, 2)),
            T.StructField("business_date", T.DateType()),
            T.StructField("note", T.StringType()),
        ]
    )
    values = [
        (
            i,
            None if i % 3 == 0 else Decimal("12345.67"),
            date(2024, 1, 1),
            None if i % 2 == 0 else "edge",
        )
        for i in range(256)
    ]
    base = spark.createDataFrame(values, schema).repartition(16)
    columns = base.columns

    def control(frame, fields):
        text = F.to_json(
            F.struct(*[F.col(c) for c in fields]), options={"ignoreNullFields": "false"}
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

    expected = control(base, columns)
    report = {"base_control": expected, "formats": {}, "vacuum": "not performed"}
    for fmt in ["parquet", "avro", "orc", "delta", "iceberg"]:
        started = time.perf_counter()
        path = args.output / fmt
        identity = "local.edges.edge_iceberg" if fmt == "iceberg" else str(path)
        if fmt == "iceberg":
            base.writeTo(identity).using("iceberg").create()
        else:
            base.write.format(fmt).mode("errorifexists").save(identity)

        def read():
            return (
                spark.table(identity) if fmt == "iceberg" else spark.read.format(fmt).load(identity)
            )

        observed = control(read(), columns)
        if observed != expected:
            raise ValueError(fmt + " edge null/decimal/date roundtrip mismatch")
        result = {"edge_control": observed}
        if fmt in {"parquet", "avro", "orc"}:
            evolved_path = str(args.output / (fmt + "_evolved"))
            base.withColumn("added", F.lit("new")).write.format(fmt).mode("errorifexists").save(
                evolved_path
            )
            evolved = spark.read.format(fmt).load(evolved_path)
            if control(evolved.select(*columns), columns) != expected:
                raise ValueError(fmt + " old-column projection mismatch")
            result["evolution"] = {
                "old_reader_projection": "same original values",
                "new_dataset_added_column": evolved.where("added='new'").count(),
                "natural_new_reader_old_files_columns": read().columns,
                "missing_added_column_in_old_files": "absent; requires explicit reader schema/default",
            }
            result["native_time_travel"] = "N/A: raw file format without external table layer"
            compact_path = str(args.output / (fmt + "_compacted"))
            before_files = len(list(path.glob("part-*")))
            read().coalesce(1).write.format(fmt).mode("errorifexists").save(compact_path)
            compact = spark.read.format(fmt).load(compact_path)
            if control(compact, columns) != expected:
                raise ValueError(fmt + " compaction changed values")
            result["compaction"] = {
                "before_data_files": before_files,
                "after_data_files": len(list(Path(compact_path).glob("part-*"))),
                "control": expected,
                "retention": "original directory retained separately",
            }
        else:
            if fmt == "delta":
                before_id = spark.sql(f"DESCRIBE HISTORY delta.`{identity}`").first().version
                before_files = spark.sql(f"DESCRIBE DETAIL delta.`{identity}`").first().numFiles
            else:
                before_id = (
                    spark.sql(
                        f"SELECT snapshot_id FROM {identity}.snapshots ORDER BY committed_at DESC"
                    )
                    .first()
                    .snapshot_id
                )
                before_files = spark.sql(f"SELECT count(*) n FROM {identity}.files").first().n
            addition = spark.createDataFrame(
                [(256, Decimal("0.00"), date(2024, 1, 2), None)], schema
            ).withColumn("added", F.lit("new"))
            if fmt == "delta":
                addition.write.format("delta").mode("append").option("mergeSchema", "true").save(
                    identity
                )
                historical = (
                    spark.read.format("delta").option("versionAsOf", before_id).load(identity)
                )
                after_id = spark.sql(f"DESCRIBE HISTORY delta.`{identity}`").first().version
            else:
                spark.sql(f"ALTER TABLE {identity} ADD COLUMN added STRING")
                addition.writeTo(identity).append()
                historical = (
                    spark.read.format("iceberg")
                    .option("snapshot-id", str(before_id))
                    .load(identity)
                )
                after_id = (
                    spark.sql(
                        f"SELECT snapshot_id FROM {identity}.snapshots ORDER BY committed_at DESC"
                    )
                    .first()
                    .snapshot_id
                )
            latest = read()
            if control(historical, columns) != expected or latest.count() != 257:
                raise ValueError(fmt + " snapshot old/new controls failed")
            if (
                latest.where("id<256 AND added IS NOT NULL").count()
                or latest.where("id=256 AND added='new'").count() != 1
            ):
                raise ValueError(fmt + " additive evolution values failed")
            all_columns = latest.columns
            latest_control = control(latest, all_columns)
            if fmt == "delta":
                spark.sql(f"OPTIMIZE delta.`{identity}`").collect()
                after_files = spark.sql(f"DESCRIBE DETAIL delta.`{identity}`").first().numFiles
            else:
                spark.sql(
                    "CALL local.system.rewrite_data_files(table => 'edges.edge_iceberg', "
                    "options => map('min-input-files','2','rewrite-all','true',"
                    "'target-file-size-bytes','134217728'))"
                ).collect()
                after_files = spark.sql(f"SELECT count(*) n FROM {identity}.files").first().n
            if control(read(), all_columns) != latest_control:
                raise ValueError(fmt + " native compaction changed values")
            result["evolution"] = {"old_rows_added_null": 256, "new_row_added_value": "new"}
            result["native_time_travel"] = {
                "before_id": before_id,
                "after_id": after_id,
                "before_control": expected,
                "after_control": latest_control,
            }
            result["compaction"] = {
                "before_base_files": before_files,
                "after_active_files": after_files,
                "control": latest_control,
                "history_retained": True,
                "vacuum": False,
            }
        result["capability_exercise_seconds"] = time.perf_counter() - started
        if fmt == "iceberg":
            storage_root = args.output / "warehouse" / "edges" / "edge_iceberg"
        else:
            storage_root = path
        result["measured_storage_root_bytes"] = sum(
            p.stat().st_size for p in storage_root.rglob("*") if p.is_file()
        )
        result["measured_storage_scope"] = (
            "original raw-format directory only; evolved/compacted siblings omitted"
            if fmt in {"parquet", "avro", "orc"}
            else "native table root including metadata and retained history"
        )
        result["omitted_sibling_bytes"] = (
            "not measured in this root figure"
            if fmt in {"parquet", "avro", "orc"}
            else "separate capability fixture directories outside table root"
        )
        report["formats"][fmt] = result
        (args.output / "capability_receipt.json").write_text(
            json.dumps(report, indent=2, default=str), encoding="utf-8"
        )
        print("CAPABILITY VERIFIED", fmt, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
