"""Fail-closed environment configuration for the isolated cloud lakehouse."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

PROJECT_ID_ENV = "DATAFORGE_LAKEHOUSE_PROJECT_ID"
BUCKET_ENV = "DATAFORGE_LAKEHOUSE_BUCKET"
REGION_ENV = "DATAFORGE_LAKEHOUSE_REGION"
BROKERS_ENV = "DATAFORGE_LAKEHOUSE_BROKERS"
SCHEMA_REGISTRY_ENV = "DATAFORGE_LAKEHOUSE_SCHEMA_REGISTRY"
TOPIC_PREFIX_ENV = "DATAFORGE_LAKEHOUSE_TOPIC_PREFIX"
MAX_OFFSETS_PER_TRIGGER_ENV = "DATAFORGE_LAKEHOUSE_MAX_OFFSETS_PER_TRIGGER"
WATERMARK_DURATION_ENV = "DATAFORGE_LAKEHOUSE_WATERMARK_DURATION"
STATE_DIR_ENV = "DATAFORGE_LAKEHOUSE_STATE_DIR"
ROOT_SUFFIX_ENV = "DATAFORGE_LAKEHOUSE_ROOT_SUFFIX"

DEFAULT_BROKERS = "kafka:9092"
DEFAULT_SCHEMA_REGISTRY = "http://schema-registry:8081"
DEFAULT_TOPIC_PREFIX = "dataforge"
DEFAULT_MAX_OFFSETS_PER_TRIGGER = 1000
DEFAULT_WATERMARK_DURATION = "10 minutes"
DEFAULT_STATE_DIR = Path("./_lakehouse_state")

_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")
_REGION_RE = re.compile(r"^[a-z]+-[a-z]+\d$")
_PREFIX_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TOPIC_PREFIX_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_ROOT_SUFFIX_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


class LakehouseConfigError(ValueError):
    """Raised when required lakehouse configuration is missing or invalid."""


@dataclass(frozen=True)
class LakehouseConfig:
    """Typed lakehouse runtime configuration loaded only from environment values."""

    project_id: str
    bucket: str
    region: str
    orders_delta_prefix: str = "delta/silver/orders"
    type_probe_delta_prefix: str = "delta/silver/type_probe"
    bronze_dataset: str = "lakehouse_bronze"
    silver_dataset: str = "lakehouse_silver"
    analytics_dataset: str = "lakehouse_analytics"
    biglake_connection: str = "dataforge_lakehouse_v2"
    brokers: str = DEFAULT_BROKERS
    registry_url: str = DEFAULT_SCHEMA_REGISTRY
    topic_prefix: str = DEFAULT_TOPIC_PREFIX
    max_offsets_per_trigger: int = DEFAULT_MAX_OFFSETS_PER_TRIGGER
    watermark_duration: str = DEFAULT_WATERMARK_DURATION
    state_dir: Path = DEFAULT_STATE_DIR
    root_suffix: str = ""

    def __post_init__(self) -> None:
        self._require_match(self.project_id, _PROJECT_RE, "project_id", "a GCP project identifier")
        if "://" in self.bucket or "/" in self.bucket:
            raise LakehouseConfigError("bucket must be a bare GCS bucket name, not a URI")
        self._require_match(self.bucket, _BUCKET_RE, "bucket", "a bare GCS bucket name")
        self._require_match(self.region, _REGION_RE, "region", "a GCP region identifier")
        for dataset in (self.bronze_dataset, self.silver_dataset, self.analytics_dataset):
            self._validate_identifier(dataset, "dataset")
        self._validate_identifier(self.biglake_connection, "biglake_connection")
        self.delta_uri(self.orders_delta_prefix)
        self.delta_uri(self.type_probe_delta_prefix)

        cleaned_brokers = self.brokers.strip()
        if not cleaned_brokers:
            raise LakehouseConfigError("brokers must be non-empty")
        object.__setattr__(self, "brokers", cleaned_brokers)

        cleaned_registry = self.registry_url.strip().rstrip("/")
        if not cleaned_registry:
            raise LakehouseConfigError("registry_url must be non-empty")
        object.__setattr__(self, "registry_url", cleaned_registry)

        cleaned_topic_prefix = self.topic_prefix.strip()
        self._require_match(
            cleaned_topic_prefix, _TOPIC_PREFIX_RE, "topic_prefix", "a valid Kafka topic prefix"
        )
        object.__setattr__(self, "topic_prefix", cleaned_topic_prefix)

        if (
            isinstance(self.max_offsets_per_trigger, bool)
            or not isinstance(self.max_offsets_per_trigger, int)
            or self.max_offsets_per_trigger <= 0
        ):
            raise LakehouseConfigError("max_offsets_per_trigger must be a positive integer")

        cleaned_watermark = self.watermark_duration.strip()
        if not cleaned_watermark:
            raise LakehouseConfigError("watermark_duration must be non-empty")
        object.__setattr__(self, "watermark_duration", cleaned_watermark)

        state_path = Path(self.state_dir)
        if not str(self.state_dir).strip():
            raise LakehouseConfigError("state_dir must be non-empty")
        object.__setattr__(self, "state_dir", state_path)

        cleaned_suffix = self.root_suffix.strip()
        if cleaned_suffix:
            self._require_match(
                cleaned_suffix,
                _ROOT_SUFFIX_RE,
                "root_suffix",
                "a lowercase alphanumeric path segment",
            )
        object.__setattr__(self, "root_suffix", cleaned_suffix)

    @staticmethod
    def _require_match(value: str, pattern: re.Pattern[str], field_name: str, expected: str) -> None:
        if not pattern.fullmatch(value):
            raise LakehouseConfigError(f"{field_name} must be {expected}")

    @staticmethod
    def _validate_identifier(value: str, field_name: str) -> None:
        if not _IDENTIFIER_RE.fullmatch(value):
            raise LakehouseConfigError(f"{field_name} must be a simple SQL identifier")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> LakehouseConfig:
        """Load configuration from environment values and fail closed when required keys are missing."""
        source: Mapping[str, str] = os.environ if environ is None else environ
        required = (PROJECT_ID_ENV, BUCKET_ENV, REGION_ENV)
        missing = [name for name in required if not source.get(name, "").strip()]
        if missing:
            raise LakehouseConfigError(
                "Missing required lakehouse environment variables: " + ", ".join(missing)
            )

        brokers = source[BROKERS_ENV] if BROKERS_ENV in source else DEFAULT_BROKERS
        registry_url = (
            source[SCHEMA_REGISTRY_ENV]
            if SCHEMA_REGISTRY_ENV in source
            else DEFAULT_SCHEMA_REGISTRY
        )
        topic_prefix = (
            source[TOPIC_PREFIX_ENV] if TOPIC_PREFIX_ENV in source else DEFAULT_TOPIC_PREFIX
        )
        watermark_duration = (
            source[WATERMARK_DURATION_ENV]
            if WATERMARK_DURATION_ENV in source
            else DEFAULT_WATERMARK_DURATION
        )
        root_suffix = source[ROOT_SUFFIX_ENV] if ROOT_SUFFIX_ENV in source else ""

        if MAX_OFFSETS_PER_TRIGGER_ENV in source:
            raw_max_offsets = source[MAX_OFFSETS_PER_TRIGGER_ENV].strip()
            try:
                max_offsets_per_trigger = int(raw_max_offsets)
            except ValueError as exc:
                raise LakehouseConfigError(
                    f"{MAX_OFFSETS_PER_TRIGGER_ENV} must be a positive integer"
                ) from exc
        else:
            max_offsets_per_trigger = DEFAULT_MAX_OFFSETS_PER_TRIGGER

        if STATE_DIR_ENV in source:
            raw_state_dir = source[STATE_DIR_ENV].strip()
            if not raw_state_dir:
                raise LakehouseConfigError("state_dir must be non-empty")
            state_dir = Path(raw_state_dir)
        else:
            state_dir = DEFAULT_STATE_DIR

        return cls(
            project_id=source[PROJECT_ID_ENV].strip(),
            bucket=source[BUCKET_ENV].strip(),
            region=source[REGION_ENV].strip(),
            brokers=brokers,
            registry_url=registry_url,
            topic_prefix=topic_prefix,
            max_offsets_per_trigger=max_offsets_per_trigger,
            watermark_duration=watermark_duration,
            state_dir=state_dir,
            root_suffix=root_suffix,
        )

    def delta_uri(self, relative_prefix: str) -> str:
        """Build a gs:// table URI from a validated relative prefix inside the dedicated bucket."""
        if (
            not relative_prefix
            or relative_prefix.startswith("/")
            or relative_prefix.endswith("/")
            or "//" in relative_prefix
            or ".." in relative_prefix.split("/")
            or not _PREFIX_RE.fullmatch(relative_prefix)
        ):
            raise LakehouseConfigError(f"Invalid lakehouse relative prefix: {relative_prefix!r}")
        return f"gs://{self.bucket}/{relative_prefix}"

    def _scoped_uri(self, root: str, subpath: str) -> str:
        prefix = f"{root}/{self.root_suffix}/{subpath}" if self.root_suffix else f"{root}/{subpath}"
        return self.delta_uri(prefix)

    @property
    def bucket_uri(self) -> str:
        return f"gs://{self.bucket}"

    @property
    def orders_uri(self) -> str:
        return self.delta_uri(self.orders_delta_prefix)

    @property
    def type_probe_uri(self) -> str:
        return self.delta_uri(self.type_probe_delta_prefix)

    def table_ref(self, dataset: str, table: str) -> str:
        self._validate_identifier(dataset, "dataset")
        self._validate_identifier(table, "table")
        return f"{self.project_id}.{dataset}.{table}"

    @property
    def orders_external_table(self) -> str:
        return self.table_ref(self.silver_dataset, "orders_ext")

    @property
    def type_probe_external_table(self) -> str:
        return self.table_ref(self.silver_dataset, "type_probe_ext")

    @property
    def biglake_connection_ref(self) -> str:
        return f"{self.project_id}.{self.region}.{self.biglake_connection}"

    # --- Kafka CDC topics ---

    @property
    def orders_topic(self) -> str:
        return f"{self.topic_prefix}.dataforge_operational.orders"

    @property
    def customers_topic(self) -> str:
        return f"{self.topic_prefix}.dataforge_operational.customers"

    @property
    def payment_events_topic(self) -> str:
        return f"{self.topic_prefix}.dataforge_operational.payment_events"

    @property
    def change_journal_topic(self) -> str:
        return f"{self.topic_prefix}.dataforge_operational.change_journal"

    @property
    def customers_dlq_topic(self) -> str:
        return f"{self.topic_prefix}.dataforge_operational.customers.dlq"

    # --- GCS lakehouse table & checkpoint paths ---

    @property
    def bronze_orders_path(self) -> str:
        return self._scoped_uri("delta", "bronze/orders_cdc")

    @property
    def bronze_customers_path(self) -> str:
        return self._scoped_uri("delta", "bronze/customers_cdc")

    @property
    def silver_orders_path(self) -> str:
        return self._scoped_uri("delta", "silver/orders")

    @property
    def customer_scd2_path(self) -> str:
        return self._scoped_uri("delta", "silver/dim_customer_scd2")

    @property
    def quarantine_path(self) -> str:
        return self._scoped_uri("dlq", "cdc_contract_failures")

    @property
    def gold_revenue_path(self) -> str:
        return self._scoped_uri("delta", "gold/revenue_5m")

    @property
    def gold_changes_path(self) -> str:
        return self._scoped_uri("delta", "gold/revenue_changes")

    @property
    def checkpoint_silver(self) -> str:
        return self._scoped_uri("checkpoints", "silver")

    @property
    def checkpoint_customers(self) -> str:
        return self._scoped_uri("checkpoints", "customers")

    @property
    def checkpoint_gold(self) -> str:
        return self._scoped_uri("checkpoints", "gold")

    # --- Local control & metrics paths ---

    @property
    def dlq_metrics_path(self) -> Path:
        return self.state_dir / "metrics" / "customer_dlq_rate.json"

    @property
    def customer_ranges_path(self) -> Path:
        return self.state_dir / "replay" / "customer_offset_ranges.json"

    @property
    def kill_marker_path(self) -> Path:
        return self.state_dir / "control" / "sink_applied.json"

    @property
    def kill_pause_path(self) -> Path:
        return self.state_dir / "control" / "pause_after_sink"
