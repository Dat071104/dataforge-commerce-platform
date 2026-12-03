"""Unit tests for M3 input verification and BigQuery raw contract loader."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from dataforge.generator_v2.manifest import build_manifest, write_manifest
from dataforge.generator_v2.schema import COMMERCE_TABLES, TABLE_COLUMNS
from scripts.m3_load_raw import (
    RawLoaderError,
    load_contract_column_specs,
    load_gcs_csvs_to_bigquery,
    to_bigquery_schema,
    upload_file_create_only,
)
from scripts.m3_verify_inputs import (
    InputVerificationError,
    partition_date_for_part,
    verify_input_directory,
)


def _create_tiny_manifested_dir(root: Path) -> tuple[Path, str]:
    root.mkdir(parents=True, exist_ok=True)
    files: list[dict[str, object]] = []
    table_rows: dict[str, int] = {}
    duplicate_rows: dict[str, int] = {}
    for table in COMMERCE_TABLES:
        tdir = root / table
        tdir.mkdir(parents=True, exist_ok=True)
        fname = "part-0000.csv" if table in {"geography", "customers", "products", "sellers", "product_sellers"} else "part-2024-01.csv"
        fpath = tdir / fname
        header = ",".join(TABLE_COLUMNS[table])
        row = ",".join("1" for _ in TABLE_COLUMNS[table])
        payload = f"{header}\n{row}\n".encode("utf-8")
        fpath.write_bytes(payload)
        files.append(
            {
                "path": f"{table}/{fname}",
                "rows": 1,
                "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
        )
        table_rows[table] = 1
        duplicate_rows[table] = 0

    manifest = build_manifest(
        root=root,
        profile="test",
        domain="commerce",
        seed=42,
        spec={"profile": "test"},
        files=files,
        table_rows=table_rows,
        duplicate_rows=duplicate_rows,
        anomaly_counts={},
    )
    write_manifest(root, manifest)
    return root, str(manifest["manifest_sha256"])


def test_partition_date_mapping_handles_monthly_and_static_files() -> None:
    assert partition_date_for_part("orders", "part-2024-05.csv") == "2024-05-01"
    assert partition_date_for_part("customer_changes", "part-2022-12.csv") == "2022-12-01"
    assert partition_date_for_part("customers", "part-0000.csv") == "2024-01-01"
    with pytest.raises(InputVerificationError):
        partition_date_for_part("orders", "part-2024-13.csv")


def test_verify_input_directory_accepts_valid_and_rejects_tamper(tmp_path: Path) -> None:
    source_dir, sha = _create_tiny_manifested_dir(tmp_path / "src")
    plan = verify_input_directory(source_dir, expected_manifest_sha256=sha)
    assert plan.total_files == 18
    assert plan.total_physical_rows == 18
    assert plan.files[0].gcs_object_path.startswith(f"m3/large-seed42/{sha}/table=")

    # Tamper a CSV file -> fails stream SHA check
    target_csv = source_dir / "orders" / "part-2024-01.csv"
    target_csv.write_bytes(target_csv.read_bytes() + b"extra\n")
    with pytest.raises(InputVerificationError, match="byte mismatch|sha256 mismatch"):
        verify_input_directory(source_dir, expected_manifest_sha256=sha)


def test_contract_column_specs_cover_all_18_tables_with_exact_types() -> None:
    specs = load_contract_column_specs()
    assert set(specs) == set(COMMERCE_TABLES)
    seg_cols = {c.name: c for c in specs["customer_segments"]}
    assert seg_cols["valid_to"].bq_type == "DATE"
    assert seg_cols["valid_to"].mode == "NULLABLE"
    item_cols = {c.name: c for c in specs["order_items"]}
    assert (item_cols["unit_price"].bq_type, item_cols["unit_price"].precision, item_cols["unit_price"].scale) == ("NUMERIC", 18, 2)
    assert (item_cols["discount_pct"].bq_type, item_cols["discount_pct"].precision, item_cols["discount_pct"].scale) == ("NUMERIC", 8, 4)
    bq_fields = to_bigquery_schema(specs["order_items"])
    assert len(bq_fields) == 6


def test_upload_file_create_only_noop_and_mismatch(tmp_path: Path) -> None:
    from google.api_core.exceptions import PreconditionFailed

    local = tmp_path / "part.csv"
    local.write_bytes(b"a,b\n1,2\n")
    sha = hashlib.sha256(local.read_bytes()).hexdigest()

    class _FakeBlob:
        def __init__(self, name: str, store: dict[str, tuple[bytes, dict[str, str]]]) -> None:
            self.name = name
            self._store = store
            self.metadata: dict[str, str] = {}
            self.size = len(store[name][0]) if name in store else None
            self.generation = 1

        def upload_from_filename(self, filename: str, **kwargs: object) -> None:
            if self.name in self._store:
                raise AssertionError("pre-check should avoid network upload on existing identical blob")
            if kwargs.get("if_generation_match") == 0 and self.name in self._store:
                raise PreconditionFailed("exists")
            self._store[self.name] = (Path(filename).read_bytes(), dict(self.metadata))
            self.size = len(self._store[self.name][0])

    class _FakeBucket:
        def __init__(self) -> None:
            self.store: dict[str, tuple[bytes, dict[str, str]]] = {}

        def blob(self, name: str) -> _FakeBlob:
            return _FakeBlob(name, self.store)

        def get_blob(self, name: str) -> _FakeBlob | None:
            if name not in self.store:
                return None
            b = _FakeBlob(name, self.store)
            b.metadata = self.store[name][1]
            b.size = len(self.store[name][0])
            return b

    class _FakeStorage:
        def __init__(self) -> None:
            self._bucket = _FakeBucket()

        def bucket(self, name: str) -> _FakeBucket:
            return self._bucket

    client = _FakeStorage()
    first = upload_file_create_only(
        client,
        bucket_name="dataforge-m3-test",
        local_path=local,
        object_path="m3/test.csv",
        expected_bytes=local.stat().st_size,
        expected_sha256=sha,
    )
    assert first["action"] == "UPLOADED"

    second = upload_file_create_only(
        client,
        bucket_name="dataforge-m3-test",
        local_path=local,
        object_path="m3/test.csv",
        expected_bytes=local.stat().st_size,
        expected_sha256=sha,
    )
    assert second["action"] == "NOOP"

    # Mismatch fails closed
    with pytest.raises(RawLoaderError, match="create-only mismatch"):
        upload_file_create_only(
            client,
            bucket_name="dataforge-m3-test",
            local_path=local,
            object_path="m3/test.csv",
            expected_bytes=local.stat().st_size + 1,
            expected_sha256=sha,
        )


def test_load_gcs_csvs_checked_noop_and_mismatch_refuses_append() -> None:
    class _FakeTable:
        def __init__(self, rows: int) -> None:
            self.num_rows = rows
            self.expires = None

    class _FakeBQ:
        def __init__(self, rows: int) -> None:
            self._rows = rows

        def get_table(self, table_id: str) -> _FakeTable:
            return _FakeTable(self._rows)

    res = load_gcs_csvs_to_bigquery(
        _FakeBQ(10),
        project_id="p1",
        dataset_id="m3_dev",
        table_name="raw_orders",
        gcs_uris=["gs://b/o.csv"],
        schema=[],
        expected_rows=10,
        labels={"phase": "m3"},
    )
    assert res["action"] == "NOOP"

    with pytest.raises(RawLoaderError, match="refusing blind append"):
        load_gcs_csvs_to_bigquery(
            _FakeBQ(9),
            project_id="p1",
            dataset_id="m3_dev",
            table_name="raw_orders",
            gcs_uris=["gs://b/o.csv"],
            schema=[],
            expected_rows=10,
            labels={"phase": "m3"},
        )
