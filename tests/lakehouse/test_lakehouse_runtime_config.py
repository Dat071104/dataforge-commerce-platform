"""Unit tests for LakehouseConfig CDC fields, topics, GCS paths, and validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from dataforge.lakehouse.config import (
    BROKERS_ENV,
    BUCKET_ENV,
    MAX_OFFSETS_PER_TRIGGER_ENV,
    PROJECT_ID_ENV,
    REGION_ENV,
    ROOT_SUFFIX_ENV,
    SCHEMA_REGISTRY_ENV,
    STATE_DIR_ENV,
    TOPIC_PREFIX_ENV,
    WATERMARK_DURATION_ENV,
    LakehouseConfig,
    LakehouseConfigError,
)
from dataforge.lakehouse.dlq import CUSTOMERS_DLQ_TOPIC, CUSTOMERS_TOPIC

SAMPLE_PROJECT = "sample-lakehouse-project"
SAMPLE_BUCKET = "sample-lakehouse-project-dataforge-lakehouse-v2"
SAMPLE_REGION = "us-central1"
BASE_ENV = {
    PROJECT_ID_ENV: SAMPLE_PROJECT,
    BUCKET_ENV: SAMPLE_BUCKET,
    REGION_ENV: SAMPLE_REGION,
}


def test_cdc_defaults_topics_gcs_paths_and_local_control_paths() -> None:
    config = LakehouseConfig.from_env(BASE_ENV)

    assert config.brokers == "kafka:9092"
    assert config.registry_url == "http://schema-registry:8081"
    assert config.topic_prefix == "dataforge"
    assert config.max_offsets_per_trigger == 1000
    assert config.watermark_duration == "10 minutes"
    assert config.state_dir == Path("./_lakehouse_state")
    assert config.root_suffix == ""

    assert config.orders_topic == "dataforge.dataforge_operational.orders"
    assert config.customers_topic == CUSTOMERS_TOPIC
    assert config.payment_events_topic == "dataforge.dataforge_operational.payment_events"
    assert config.change_journal_topic == "dataforge.dataforge_operational.change_journal"
    assert config.customers_dlq_topic == CUSTOMERS_DLQ_TOPIC

    assert config.bronze_orders_path == f"gs://{SAMPLE_BUCKET}/delta/bronze/orders_cdc"
    assert config.bronze_customers_path == f"gs://{SAMPLE_BUCKET}/delta/bronze/customers_cdc"
    assert config.silver_orders_path == f"gs://{SAMPLE_BUCKET}/delta/silver/orders"
    assert config.customer_scd2_path == f"gs://{SAMPLE_BUCKET}/delta/silver/dim_customer_scd2"
    assert config.quarantine_path == f"gs://{SAMPLE_BUCKET}/dlq/cdc_contract_failures"
    assert config.gold_revenue_path == f"gs://{SAMPLE_BUCKET}/delta/gold/revenue_5m"
    assert config.gold_changes_path == f"gs://{SAMPLE_BUCKET}/delta/gold/revenue_changes"
    assert config.checkpoint_silver == f"gs://{SAMPLE_BUCKET}/checkpoints/silver"
    assert config.checkpoint_customers == f"gs://{SAMPLE_BUCKET}/checkpoints/customers"
    assert config.checkpoint_gold == f"gs://{SAMPLE_BUCKET}/checkpoints/gold"

    assert config.dlq_metrics_path == Path("./_lakehouse_state/metrics/customer_dlq_rate.json")
    assert config.customer_ranges_path == Path(
        "./_lakehouse_state/replay/customer_offset_ranges.json"
    )
    assert config.kill_marker_path == Path("./_lakehouse_state/control/sink_applied.json")
    assert config.kill_pause_path == Path("./_lakehouse_state/control/pause_after_sink")


def test_cdc_env_overrides_root_suffix_and_trailing_slash_stripping() -> None:
    env = {
        **BASE_ENV,
        BROKERS_ENV: "127.0.0.1:19093",
        SCHEMA_REGISTRY_ENV: "http://127.0.0.1:18081///",
        TOPIC_PREFIX_ENV: "custom_prefix",
        MAX_OFFSETS_PER_TRIGGER_ENV: "2500",
        WATERMARK_DURATION_ENV: "15 minutes",
        STATE_DIR_ENV: "/tmp/lakehouse_state",
        ROOT_SUFFIX_ENV: "killed-run_1",
    }
    config = LakehouseConfig.from_env(env)

    assert config.brokers == "127.0.0.1:19093"
    assert config.registry_url == "http://127.0.0.1:18081"
    assert config.orders_topic == "custom_prefix.dataforge_operational.orders"
    assert config.customers_topic == "custom_prefix.dataforge_operational.customers"
    assert config.customers_dlq_topic == "custom_prefix.dataforge_operational.customers.dlq"
    assert config.max_offsets_per_trigger == 2500
    assert config.watermark_duration == "15 minutes"
    assert config.state_dir == Path("/tmp/lakehouse_state")
    assert config.root_suffix == "killed-run_1"

    assert (
        config.bronze_orders_path
        == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/bronze/orders_cdc"
    )
    assert (
        config.bronze_customers_path
        == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/bronze/customers_cdc"
    )
    assert config.silver_orders_path == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/silver/orders"
    assert (
        config.customer_scd2_path
        == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/silver/dim_customer_scd2"
    )
    assert (
        config.quarantine_path
        == f"gs://{SAMPLE_BUCKET}/dlq/killed-run_1/cdc_contract_failures"
    )
    assert config.gold_revenue_path == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/gold/revenue_5m"
    assert (
        config.gold_changes_path
        == f"gs://{SAMPLE_BUCKET}/delta/killed-run_1/gold/revenue_changes"
    )
    assert config.checkpoint_silver == f"gs://{SAMPLE_BUCKET}/checkpoints/killed-run_1/silver"
    assert (
        config.checkpoint_customers == f"gs://{SAMPLE_BUCKET}/checkpoints/killed-run_1/customers"
    )
    assert config.checkpoint_gold == f"gs://{SAMPLE_BUCKET}/checkpoints/killed-run_1/gold"


@pytest.mark.parametrize(
    ("env_key", "bad_value"),
    [
        (MAX_OFFSETS_PER_TRIGGER_ENV, "0"),
        (MAX_OFFSETS_PER_TRIGGER_ENV, "-5"),
        (MAX_OFFSETS_PER_TRIGGER_ENV, "many"),
        (WATERMARK_DURATION_ENV, "   "),
        (BROKERS_ENV, "  "),
        (SCHEMA_REGISTRY_ENV, "///"),
        (TOPIC_PREFIX_ENV, "bad/topic"),
        (STATE_DIR_ENV, "   "),
        (ROOT_SUFFIX_ENV, "UpperCase"),
        (ROOT_SUFFIX_ENV, "nested/path"),
        (ROOT_SUFFIX_ENV, "../escape"),
        (ROOT_SUFFIX_ENV, "-leading-dash"),
    ],
)
def test_invalid_cdc_env_values_fail_closed(env_key: str, bad_value: str) -> None:
    env = {**BASE_ENV, env_key: bad_value}

    with pytest.raises(LakehouseConfigError):
        LakehouseConfig.from_env(env)


def test_bool_max_offsets_per_trigger_rejected() -> None:
    with pytest.raises(LakehouseConfigError, match="max_offsets_per_trigger"):
        LakehouseConfig(
            project_id=SAMPLE_PROJECT,
            bucket=SAMPLE_BUCKET,
            region=SAMPLE_REGION,
            max_offsets_per_trigger=True,
        )
