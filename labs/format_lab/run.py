"""Five-format experiment on a frozen unique-key million-payment slice."""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import time
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

FORMATS = ["parquet", "avro", "orc", "delta", "iceberg"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report: dict = {
        "protocol": {
            "logical_rows": 1_000_000,
            "warmups": 1,
            "repetitions": 5,
            "order": "rotating",
            "master": "local[4]",
            "driver_memory": "8g",
            "input_cache": "memory/disk fixed source for equal writes",
            "read_cache": "no Spark cache; OS cache not flushed, rotated order",
            "codec": "snappy where supported",
            "write_partitions": 16,
        },
        "runs": [],
    }
    result_file = args.output / "receipt.json"

    def save() -> None:
        result_file.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("dataforge-m4-format-lab")
        .config("spark.driver.memory", "8g")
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
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.lab")
    report["runtime"] = {
        "spark": spark.version,
        "scala": spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
        "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
    }
    manifest = json.loads((args.input / "_MANIFEST.json").read_text(encoding="utf-8"))
    if (
        manifest["manifest_sha256"]
        != "3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1"
    ):
        raise ValueError("unapproved accepted large source")
    for record in manifest["files"]:
        if record["path"].startswith("payments/"):
            path = args.input / record["path"]
            if hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
                raise ValueError("input payment file changed")
    schema = T.StructType(
        [
            T.StructField("payment_id", T.StringType()),
            T.StructField("order_id", T.StringType()),
            T.StructField("payment_date", T.DateType()),
            T.StructField("amount", T.DecimalType(18, 2)),
            T.StructField("status", T.StringType()),
            T.StructField("method", T.StringType()),
        ]
    )
    original = (
        spark.read.schema(schema)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(args.input / "payments/*.csv"))
    )
    payload = F.to_json(
        F.struct(*[F.col(c) for c in original.columns]), options={"ignoreNullFields": "false"}
    )
    if (
        original.groupBy("payment_id")
        .agg(F.countDistinct(payload).alias("versions"))
        .where("versions>1")
        .limit(1)
        .count()
    ):
        raise ValueError("conflicting duplicate payment keys")
    source = (
        original.dropDuplicates(["payment_id"])
        .orderBy("payment_id")
        .limit(1_000_000)
        .repartition(16)
        .cache()
    )
    if source.count() != 1_000_000:
        raise ValueError("slice does not contain one million logical rows")
    columns = source.columns

    def control(frame) -> dict:
        canonical = F.to_json(
            F.struct(*[F.col(c) for c in columns]), options={"ignoreNullFields": "false"}
        )
        row = (
            frame.select(F.sha2(canonical, 256).alias("row_hash"))
            .agg(
                F.count("*").alias("rows"),
                F.sha2(F.concat_ws("", F.sort_array(F.collect_list("row_hash"))), 256).alias(
                    "hash"
                ),
            )
            .first()
        )
        return {"rows": row.rows, "hash": row.hash}

    expected = control(source)
    report["input"] = {
        "manifest_identity": manifest["manifest_sha256"],
        "selection": "drop exact duplicate payment_id; reject conflicting versions; first 1000000 lexical payment_id",
        "schema": source.schema.jsonValue(),
        "control": expected,
    }
    save()

    def write(frame, fmt: str, identity: str):
        if fmt == "iceberg":
            name = "local.lab." + identity
            frame.writeTo(name).using("iceberg").tableProperty(
                "write.parquet.compression-codec", "snappy"
            ).create()
            location = (
                spark.sql(f"DESCRIBE TABLE EXTENDED {name}")
                .where("col_name='Location'")
                .first()
                .data_type
            )
            return name, Path(urlparse(location).path)
        path = args.output / identity
        frame.write.format(fmt).option("compression", "snappy").mode("errorifexists").save(
            str(path)
        )
        return str(path), path

    def read(fmt: str, identity: str):
        return spark.table(identity) if fmt == "iceberg" else spark.read.format(fmt).load(identity)

    for repetition in range(6):
        order = FORMATS[repetition % 5 :] + FORMATS[: repetition % 5]
        for fmt in order:
            start = time.perf_counter()
            identity, path = write(source, fmt, f"rep{repetition}_{fmt}")
            written = time.perf_counter() - start
            frame = read(fmt, identity)
            start = time.perf_counter()
            observed = control(frame)
            elapsed = time.perf_counter() - start
            if observed != expected:
                raise ValueError(f"{fmt} full canonical value control failed")
            filtered = frame.where("payment_date=DATE '2024-01-01'").select("payment_id", "amount")
            start = time.perf_counter()
            filtered_count = filtered.count()
            filter_elapsed = time.perf_counter() - start
            plan = filtered._jdf.queryExecution().executedPlan().toString()
            (args.output / f"rep{repetition}_{fmt}_filtered_plan.txt").write_text(
                plan, encoding="utf-8"
            )
            total_bytes = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
            data_files = [
                p
                for p in path.rglob("*")
                if p.is_file() and p.suffix in {".parquet", ".avro", ".orc"}
            ]
            report["runs"].append(
                {
                    "format": fmt,
                    "repetition": repetition,
                    "warmup": repetition == 0,
                    "write_seconds": written,
                    "full_read_hash_seconds": elapsed,
                    "filtered_projected_count": filtered_count,
                    "filtered_projected_seconds": filter_elapsed,
                    "total_bytes": total_bytes,
                    "data_bytes": sum(p.stat().st_size for p in data_files),
                    "data_files": len(data_files),
                    "identity": identity,
                    "control": observed,
                    "plan": f"rep{repetition}_{fmt}_filtered_plan.txt",
                }
            )
            save()
            print("VERIFIED", repetition, fmt, total_bytes, flush=True)
    report["summary"] = {}
    for fmt in FORMATS:
        measured = [r for r in report["runs"] if r["format"] == fmt and not r["warmup"]]
        report["summary"][fmt] = {}
        for metric in [
            "write_seconds",
            "full_read_hash_seconds",
            "filtered_projected_seconds",
            "total_bytes",
        ]:
            values = [r[metric] for r in measured]
            report["summary"][fmt][metric] = {
                "median": statistics.median(values),
                "p95_inclusive": statistics.quantiles(values, n=20, method="inclusive")[18],
                "min": min(values),
                "max": max(values),
            }
    report["status"] = "FIVE_FORMAT_EQUALITY_AND_TIMINGS_VERIFIED"
    save()
    spark.stop()


if __name__ == "__main__":
    main()
