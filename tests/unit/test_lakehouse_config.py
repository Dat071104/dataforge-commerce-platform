"""Unit tests for fail-closed lakehouse configuration and GCS URI builders."""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from dataforge.lakehouse.config import (
    BUCKET_ENV,
    PROJECT_ID_ENV,
    REGION_ENV,
    LakehouseConfig,
    LakehouseConfigError,
)

SAMPLE_PROJECT = "sample-lakehouse-project"
SAMPLE_BUCKET = "sample-lakehouse-project-dataforge-lakehouse-v2"
SAMPLE_REGION = "us-central1"
VALID_ENV = {
    PROJECT_ID_ENV: SAMPLE_PROJECT,
    BUCKET_ENV: SAMPLE_BUCKET,
    REGION_ENV: SAMPLE_REGION,
}


def test_from_env_loads_required_values_and_builds_uris() -> None:
    config = LakehouseConfig.from_env(VALID_ENV)

    assert config.project_id == SAMPLE_PROJECT
    assert config.bucket == SAMPLE_BUCKET
    assert config.region == SAMPLE_REGION
    assert config.bucket_uri == f"gs://{SAMPLE_BUCKET}"
    assert config.orders_uri == f"gs://{SAMPLE_BUCKET}/delta/silver/orders"
    assert config.type_probe_uri == f"gs://{SAMPLE_BUCKET}/delta/silver/type_probe"
    assert config.delta_uri("checkpoints/silver") == f"gs://{SAMPLE_BUCKET}/checkpoints/silver"
    assert config.orders_external_table == (
        f"{SAMPLE_PROJECT}.lakehouse_silver.orders_ext"
    )
    assert config.type_probe_external_table == (
        f"{SAMPLE_PROJECT}.lakehouse_silver.type_probe_ext"
    )
    assert config.biglake_connection_ref == (
        f"{SAMPLE_PROJECT}.{SAMPLE_REGION}.dataforge_lakehouse_v2"
    )


@pytest.mark.parametrize("missing_key", [PROJECT_ID_ENV, BUCKET_ENV, REGION_ENV])
def test_from_env_fails_closed_when_required_value_missing(missing_key: str) -> None:
    environ = dict(VALID_ENV)
    del environ[missing_key]

    with pytest.raises(LakehouseConfigError, match=missing_key):
        LakehouseConfig.from_env(environ)


def test_from_env_fails_closed_when_values_are_blank() -> None:
    environ = dict(VALID_ENV)
    environ[PROJECT_ID_ENV] = "   "
    environ[BUCKET_ENV] = ""

    with pytest.raises(LakehouseConfigError) as exc_info:
        LakehouseConfig.from_env(environ)

    message = str(exc_info.value)
    assert PROJECT_ID_ENV in message
    assert BUCKET_ENV in message
    assert REGION_ENV not in message


def test_from_env_uses_process_environment_when_environ_is_not_supplied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key, value in VALID_ENV.items():
        monkeypatch.setenv(key, value)

    config = LakehouseConfig.from_env()

    assert config.project_id == SAMPLE_PROJECT
    assert config.bucket == SAMPLE_BUCKET


@pytest.mark.parametrize(
    ("field_name", "kwargs"),
    [
        ("project_id", {"project_id": "Bad_Project"}),
        ("project_id", {"project_id": "short"}),
        ("bucket", {"bucket": f"gs://{SAMPLE_BUCKET}"}),
        ("bucket", {"bucket": "Bucket-With-Caps"}),
        ("bucket", {"bucket": "bucket/child"}),
        ("bucket", {"bucket": "ab"}),
        ("region", {"region": "central"}),
        ("region", {"region": "us-central-1-extra"}),
    ],
)
def test_invalid_fields_fail_closed(field_name: str, kwargs: dict[str, str]) -> None:
    values = {
        "project_id": SAMPLE_PROJECT,
        "bucket": SAMPLE_BUCKET,
        "region": SAMPLE_REGION,
    }
    values.update(kwargs)

    with pytest.raises(LakehouseConfigError, match=field_name):
        LakehouseConfig(**values)


@pytest.mark.parametrize(
    "bad_prefix",
    [
        "",
        "/delta/silver/orders",
        "delta/silver/orders/",
        "delta//orders",
        "delta/../orders",
        "gs://other-bucket/delta",
        "delta/orders?x=1",
        "delta/orders with space",
    ],
)
def test_delta_uri_rejects_unsafe_prefixes(bad_prefix: str) -> None:
    config = LakehouseConfig.from_env(VALID_ENV)

    with pytest.raises(LakehouseConfigError):
        config.delta_uri(bad_prefix)


@pytest.mark.parametrize(
    ("dataset", "table"),
    [
        ("lakehouse_silver", "orders; DROP TABLE x"),
        ("lakehouse-silver", "orders_ext"),
        ("lakehouse_silver", "1orders"),
        ("", "orders_ext"),
    ],
)
def test_table_ref_rejects_unsafe_identifiers(dataset: str, table: str) -> None:
    config = LakehouseConfig.from_env(VALID_ENV)

    with pytest.raises(LakehouseConfigError):
        config.table_ref(dataset, table)


def test_config_is_immutable() -> None:
    config = LakehouseConfig.from_env(VALID_ENV)

    with pytest.raises(FrozenInstanceError):
        config.bucket = "another-bucket"  # type: ignore[misc]


def test_error_messages_do_not_embed_environment_values() -> None:
    environ = dict(VALID_ENV)
    environ[PROJECT_ID_ENV] = "invalid-Project"

    with pytest.raises(LakehouseConfigError) as exc_info:
        LakehouseConfig.from_env(environ)

    assert "invalid-Project" not in str(exc_info.value)
