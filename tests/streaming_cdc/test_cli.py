from __future__ import annotations

from labs.streaming_cdc import cli


def test_startup_log_redaction_removes_local_passwords(tmp_path, monkeypatch):
    local_env = tmp_path / "w8.env"
    local_env.write_text(
        "POSTGRES_PASSWORD=local-password-value\n"
        "DATAFORGE_W8_DB_PASSWORD=local-password-value\n"
        "DATAFORGE_W8_TOKEN=local-token-value\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(cli, "LOCAL_ENV_FILE", local_env)

    redacted = cli._redact_local_secrets(
        "password=local-password-value token=local-token-value"
    )

    assert "local-password-value" not in redacted
    assert "local-token-value" not in redacted
    assert redacted == "password=[REDACTED] token=[REDACTED]"


def test_order_topic_partition_sweep_target_and_description_parser():
    assert cli.configured_order_topic_partitions({}) == 3
    assert cli.configured_order_topic_partitions(
        {"DATAFORGE_W8_ORDER_TOPIC_PARTITIONS": "6"}
    ) == 6
    assert cli.partition_count_from_description(
        "Topic: orders\tPartitionCount: 6\tReplicationFactor: 1"
    ) == 6


def test_order_topic_partition_target_rejects_invalid_values():
    import pytest

    with pytest.raises(ValueError, match="must be positive"):
        cli.configured_order_topic_partitions({"DATAFORGE_W8_ORDER_TOPIC_PARTITIONS": "0"})
    with pytest.raises(ValueError, match="must be an integer"):
        cli.configured_order_topic_partitions({"DATAFORGE_W8_ORDER_TOPIC_PARTITIONS": "many"})
    with pytest.raises(ValueError, match="partition count"):
        cli.partition_count_from_description("Kafka describe output was empty")


def test_startup_component_wait_is_bounded_by_requested_and_remaining_budget():
    assert cli._startup_component_wait_seconds(900, {}) == 180
    assert cli._startup_component_wait_seconds(
        900, {"DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC": "600"}
    ) == 600
    assert cli._startup_component_wait_seconds(
        120, {"DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC": "600"}
    ) == 120


def test_startup_component_wait_rejects_invalid_values():
    import pytest

    with pytest.raises(ValueError, match="must be positive"):
        cli._startup_component_wait_seconds(
            900, {"DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC": "0"}
        )
    with pytest.raises(ValueError, match="must be an integer"):
        cli._startup_component_wait_seconds(
            900, {"DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC": "later"}
        )


def test_docker_lock_path_is_portable_and_can_be_shared(tmp_path, monkeypatch):
    configured = tmp_path / "shared-docker-lock"
    monkeypatch.setenv("DATAFORGE_W8_DOCKER_LOCK", str(configured))

    assert cli._docker_lock_path() == configured

    monkeypatch.delenv("DATAFORGE_W8_DOCKER_LOCK")
    default = cli._docker_lock_path()
    assert default.name == "dataforge-w8-docker.lock"
