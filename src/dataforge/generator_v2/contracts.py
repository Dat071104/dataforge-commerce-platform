"""ODCS contract loading and streaming validation of generator part files."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
import tempfile
from collections.abc import Iterable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .schema import COMMERCE_TABLES, LOGICAL_TYPES, TABLE_COLUMNS

CONTRACT_ROOT = Path(__file__).resolve().parents[3] / "contracts" / "commerce"


class ContractValidationError(ValueError):
    """A generated file violates its published ODCS contract."""


def _load_yaml(path: Path) -> dict[str, Any]:
    import yaml

    try:
        value = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ContractValidationError(f"cannot read contract {path.name}: {exc}") from exc
    if not isinstance(value, dict):
        raise ContractValidationError(f"contract {path.name} must be a YAML mapping")
    return value


def _table_node(contract: dict[str, Any], table: str) -> dict[str, Any]:
    schema = contract.get("schema")
    if not isinstance(schema, list) or len(schema) != 1 or not isinstance(schema[0], dict):
        raise ContractValidationError(f"{table}: contract must contain exactly one table schema")
    node = schema[0]
    if node.get("name") != table:
        raise ContractValidationError(f"{table}: contract schema name does not match table")
    return node


def _contract_metadata(
    table: str,
) -> tuple[list[str], tuple[str, ...], dict[str, set[str]], list[dict[str, Any]], set[str]]:
    path = CONTRACT_ROOT / f"{table}.yaml"
    contract = _load_yaml(path)
    node = _table_node(contract, table)
    properties = node.get("properties")
    if not isinstance(properties, list):
        raise ContractValidationError(f"{table}: contract properties must be a list")
    names: list[str] = []
    key_positions: list[tuple[int, str]] = []
    enums: dict[str, set[str]] = {}
    required_columns: set[str] = set()
    for prop in properties:
        if not isinstance(prop, dict) or not isinstance(prop.get("name"), str):
            raise ContractValidationError(f"{table}: invalid property definition")
        name = prop["name"]
        names.append(name)
        if prop.get("required") is True:
            required_columns.add(name)
        if prop.get("primaryKey") is True:
            position = prop.get("primaryKeyPosition")
            if not isinstance(position, int):
                raise ContractValidationError(f"{table}.{name}: missing primaryKeyPosition")
            key_positions.append((position, name))
        values: set[str] = set()
        quality = prop.get("quality", [])
        if isinstance(quality, list):
            for check in quality:
                if isinstance(check, dict):
                    arguments = check.get("arguments")
                    valid_values = arguments.get("validValues") if isinstance(arguments, dict) else None
                    if isinstance(valid_values, list):
                        values.update(str(value) for value in valid_values)
        if values:
            enums[name] = values
    if names != list(TABLE_COLUMNS[table]):
        raise ContractValidationError(f"{table}: contract column order differs from generator schema")
    key_positions.sort()
    primary_key = tuple(name for _, name in key_positions)
    if not primary_key:
        raise ContractValidationError(f"{table}: contract does not declare a primary key")
    custom = contract.get("customProperties", [])
    foreign_keys: list[dict[str, Any]] = []
    if isinstance(custom, list):
        for item in custom:
            if isinstance(item, dict) and item.get("property") == "foreignKeys":
                value = item.get("value")
                if isinstance(value, list):
                    foreign_keys = [entry for entry in value if isinstance(entry, dict)]
    return names, primary_key, enums, foreign_keys, required_columns


def _check_value(table: str, column: str, value: str, logical_type: str) -> None:
    try:
        if logical_type == "integer":
            int(value)
        elif logical_type == "number":
            parsed = Decimal(value)
            if not parsed.is_finite():
                raise ValueError("must be finite")
        elif logical_type == "date":
            parsed_date = date.fromisoformat(value)
            if parsed_date.isoformat() != value:
                raise ValueError("must use YYYY-MM-DD")
        elif logical_type == "timestamp":
            parsed_timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed_timestamp.tzinfo is None or parsed_timestamp.utcoffset() is None:
                raise ValueError("must include a UTC offset")
        elif logical_type == "boolean":
            if value not in {"true", "false"}:
                raise ValueError("must be true or false")
    except (ValueError, InvalidOperation) as exc:
        raise ContractValidationError(f"{table}.{column}: invalid {logical_type} value {value!r}: {exc}") from exc


def _canonical_hash(values: Iterable[str]) -> str:
    payload = json.dumps(list(values), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _sqlite_register(
    cursor: sqlite3.Cursor,
    table: str,
    primary_key_values: tuple[str, ...],
    row: tuple[str, ...],
) -> None:
    key_hash = _canonical_hash(primary_key_values)
    row_hash = _canonical_hash(row)
    cursor.execute(
        "INSERT INTO seen_keys(table_name,key_hash,row_hash,conflict) VALUES(?,?,?,0) "
        "ON CONFLICT(table_name,key_hash) DO UPDATE SET conflict = "
        "CASE WHEN seen_keys.row_hash = excluded.row_hash THEN seen_keys.conflict ELSE 1 END",
        (table, key_hash, row_hash),
    )


def _validate_file(
    *,
    table: str,
    path: Path,
    cursor: sqlite3.Cursor,
    collect_keys: bool,
) -> set[tuple[str, ...]]:
    names, primary_key, enums, _, required_columns = _contract_metadata(table)
    indexes = {name: index for index, name in enumerate(names)}
    type_map = LOGICAL_TYPES.get(table, {})
    key_indexes = tuple(indexes[name] for name in primary_key)
    keys: set[tuple[str, ...]] = set()
    try:
        stream = path.open("r", encoding="utf-8", newline="")
    except OSError as exc:
        raise ContractValidationError(f"{table}: cannot read {path.name}: {exc}") from exc
    with stream:
        reader = csv.reader(stream)
        header = next(reader, None)
        if header != names:
            raise ContractValidationError(f"{table}: header/column order mismatch in {path.name}")
        for row_number, values in enumerate(reader, start=2):
            if len(values) != len(names):
                raise ContractValidationError(f"{table}: row {row_number} has {len(values)} columns, expected {len(names)}")
            row = tuple(values)
            for index, (column, value) in enumerate(zip(names, row)):
                if value == "":
                    if column in required_columns:
                        raise ContractValidationError(f"{table}: row {row_number} required field {column} is empty")
                    continue
                _check_value(table, column, value, type_map.get(column, "string"))
                allowed = enums.get(column)
                if allowed is not None and value not in allowed:
                    raise ContractValidationError(
                        f"{table}: row {row_number} has unknown {column} enum {value!r}"
                    )
            key = tuple(row[index] for index in key_indexes)
            if any(value == "" for value in key):
                raise ContractValidationError(f"{table}: row {row_number} has an empty primary key")
            _sqlite_register(cursor, table, key, row)
            if collect_keys:
                keys.add(key)
    return keys


def _foreign_keys(table: str) -> list[dict[str, Any]]:
    return _contract_metadata(table)[3]


def _validate_references(
    *,
    table: str,
    path: Path,
    global_keys: dict[str, set[tuple[str, ...]]],
    month_keys: dict[str, set[tuple[str, ...]]],
) -> None:
    foreign_keys = _foreign_keys(table)
    if not foreign_keys:
        return
    columns = list(TABLE_COLUMNS[table])
    indexes = {name: index for index, name in enumerate(columns)}
    with path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        next(reader, None)
        for row_number, row in enumerate(reader, start=2):
            for foreign_key in foreign_keys:
                source_columns = foreign_key.get("columns")
                target = foreign_key.get("references")
                if not isinstance(source_columns, list) or not isinstance(target, dict):
                    raise ContractValidationError(f"{table}: malformed foreign-key metadata")
                target_table = target.get("table")
                target_columns = target.get("columns")
                if not isinstance(target_table, str) or not isinstance(target_columns, list):
                    raise ContractValidationError(f"{table}: malformed foreign-key target")
                target_keys = month_keys.get(target_table, global_keys.get(target_table, set()))
                source_key = tuple(row[indexes[str(column)]] for column in source_columns)
                if source_key not in target_keys:
                    raise ContractValidationError(
                        f"{table}: row {row_number} foreign key {source_key!r} does not resolve to {target_table}.{target_columns}"
                    )


def validate_output(root: Path) -> None:
    """Validate every CSV part, using disk-backed PK checks and monthly FK sets."""
    files: dict[str, list[Path]] = {
        table: sorted((root / table).glob("part-*.csv")) for table in COMMERCE_TABLES
    }
    missing = [table for table, paths in files.items() if not paths]
    if missing:
        raise ContractValidationError(f"missing contract data files for: {', '.join(missing)}")

    with tempfile.TemporaryDirectory(prefix="dataforge-contract-") as temporary:
        connection = sqlite3.connect(Path(temporary) / "keys.sqlite")
        try:
            connection.execute("PRAGMA journal_mode=OFF")
            connection.execute("PRAGMA synchronous=OFF")
            connection.execute("PRAGMA cache_size=-32768")
            connection.execute(
                "CREATE TABLE seen_keys (table_name TEXT NOT NULL, key_hash TEXT NOT NULL, "
                "row_hash TEXT NOT NULL, conflict INTEGER NOT NULL DEFAULT 0, "
                "PRIMARY KEY(table_name,key_hash)) WITHOUT ROWID"
            )
            cursor = connection.cursor()
            global_keys: dict[str, set[tuple[str, ...]]] = {}
            for table in ("geography", "customers", "products", "sellers", "promotions"):
                collected: set[tuple[str, ...]] = set()
                for path in files[table]:
                    collected.update(
                        _validate_file(table=table, path=path, cursor=cursor, collect_keys=True)
                    )
                    connection.commit()
                global_keys[table] = collected
            for table in ("product_sellers", "customer_changes", "customer_segments"):
                for path in files[table]:
                    _validate_file(table=table, path=path, cursor=cursor, collect_keys=False)
                    _validate_references(
                        table=table, path=path, global_keys=global_keys, month_keys={}
                    )
                    connection.commit()

            month_names = sorted({
                path.stem.removeprefix("part-")
                for table in COMMERCE_TABLES
                for path in files[table]
                if path.stem != "part-0000"
            })
            local_order_tables = (
                "orders", "order_items", "payments", "shipments", "returns",
                "order_promotions", "shipment_items", "inventory", "weather_daily", "order_changes",
            )
            for month in month_names:
                month_keys: dict[str, set[tuple[str, ...]]] = {}
                for table in local_order_tables:
                    matching = [path for path in files[table] if path.stem == f"part-{month}"]
                    for path in matching:
                        collect = table in {"orders", "order_items", "shipments"}
                        keys = _validate_file(table=table, path=path, cursor=cursor, collect_keys=collect)
                        if collect:
                            month_keys[table] = keys
                        _validate_references(
                            table=table,
                            path=path,
                            global_keys=global_keys,
                            month_keys=month_keys,
                        )
                    connection.commit()
            conflicts = connection.execute(
                "SELECT table_name FROM seen_keys WHERE conflict=1 LIMIT 1"
            ).fetchone()
            if conflicts:
                raise ContractValidationError(
                    f"{conflicts[0]} has a conflicting primary-key duplicate after exact-row dedupe"
                )
        finally:
            connection.close()
