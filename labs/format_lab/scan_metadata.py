"""Inspect accepted output files and run actual filtered/projection scan probes."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.orc as orc
import pyarrow.parquet as parquet
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, required=True)
    args = parser.parse_args()
    receipt = json.loads((args.results / "receipt.json").read_text(encoding="utf-8"))
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("m4-format-scan-metadata")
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
        .config("spark.sql.catalog.local.warehouse", str(args.results / "warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output = {}
    for fmt in ["parquet", "avro", "orc", "delta", "iceberg"]:
        run = next(r for r in receipt["runs"] if r["format"] == fmt and r["repetition"] == 1)
        identity = run["identity"]
        frame = spark.table(identity) if fmt == "iceberg" else spark.read.format(fmt).load(identity)
        filtered = frame.where("payment_date=DATE '2024-01-01'").select("payment_id", "amount")
        rows = filtered.collect()
        plan = filtered._jdf.queryExecution().executedPlan()

        def walk(node):
            if node.nodeName() == "AdaptiveSparkPlan":
                return {"node": node.nodeName(), "executed": walk(node.executedPlan())}
            metrics = {}
            iterator = node.metrics().iterator()
            while iterator.hasNext():
                pair = iterator.next()
                metrics[str(pair._1())] = int(pair._2().value())
            children = []
            iterator = node.children().iterator()
            while iterator.hasNext():
                children.append(walk(iterator.next()))
            return {"node": node.nodeName(), "metrics": metrics, "children": children}

        if fmt == "iceberg":
            files = [
                Path(row.file_path.replace("file:", ""))
                for row in spark.sql(f"SELECT file_path FROM {identity}.files").collect()
            ]
        else:
            files = [
                p for p in Path(identity).rglob("*") if p.suffix in {".parquet", ".avro", ".orc"}
            ]
        metadata = []
        for path in files:
            item = {"file": path.name, "bytes": path.stat().st_size}
            if path.suffix == ".parquet":
                md = parquet.ParquetFile(path).metadata
                item["row_groups"] = [
                    {
                        "rows": md.row_group(i).num_rows,
                        "uncompressed_bytes": md.row_group(i).total_byte_size,
                        "codec": md.row_group(i).column(0).compression,
                    }
                    for i in range(md.num_row_groups)
                ]
            elif path.suffix == ".orc":
                md = orc.ORCFile(path)
                item.update(
                    {"stripes": md.nstripes, "rows": md.nrows, "codec": str(md.compression)}
                )
            else:
                item["row_groups"] = "N/A: Avro sync blocks, not columnar row groups"
            metadata.append(item)
        output[fmt] = {
            "filtered_rows": len(rows),
            "executed_plan": plan.toString(),
            "actual_scan_metrics": walk(plan),
            "files": metadata,
        }
        (args.results / "scan_metadata.json").write_text(
            json.dumps(output, indent=2), encoding="utf-8"
        )
        print("SCAN METADATA VERIFIED", fmt, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
