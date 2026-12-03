from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import pytest

from dataforge.generator_v2 import ProfileSpec, generate_dataset
from dataforge.generator_v2.contracts import ContractValidationError, validate_output


def _generate_test_scale(root: Path) -> Path:
    spec = ProfileSpec(
        name="test-scale",
        orders=2_000,
        customers=250,
        products=50,
        sellers=8,
        start_date=date(2024, 10, 1),
        end_date=date(2024, 12, 31),
    )
    output = root / "commerce"
    result = generate_dataset("test-scale", seed=42, output=output, spec=spec)
    assert result["total_lines"] > 0
    return output


def test_contract_validator_rejects_header_null_key_and_unknown_enum(tmp_path: Path) -> None:
    output = _generate_test_scale(tmp_path)
    orders_path = sorted((output / "orders").glob("part-*.csv"))[0]
    original = orders_path.read_bytes()

    with orders_path.open("r", encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[0].append("unexpected_column")
    for row in rows[1:]:
        row.append("extra")
    with orders_path.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)
    with pytest.raises(ContractValidationError, match="header/column order"):
        validate_output(output)

    orders_path.write_bytes(original)
    with orders_path.open("r", encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[1][0] = ""
    with orders_path.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)
    with pytest.raises(ContractValidationError, match="required field order_id"):
        validate_output(output)

    orders_path.write_bytes(original)
    with orders_path.open("r", encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[1][4] = "mystery"
    with orders_path.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)
    with pytest.raises(ContractValidationError, match="unknown status enum"):
        validate_output(output)
