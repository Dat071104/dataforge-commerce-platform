from __future__ import annotations

from labs.streaming_cdc.stream import SPARK_EXTRA_PACKAGES, _configure_spark_builder, _stream_tuning


def test_delta_builder_receives_kafka_and_avro_packages():
    calls = {}

    def fake_delta_configurator(builder, *, extra_packages):
        calls["builder"] = builder
        calls["extra_packages"] = extra_packages
        return "configured-builder"

    result = _configure_spark_builder("spark-builder", fake_delta_configurator)

    assert result == "configured-builder"
    assert calls == {
        "builder": "spark-builder",
        "extra_packages": list(SPARK_EXTRA_PACKAGES),
    }


def test_stream_tuning_defaults_and_measurement_overrides():
    assert _stream_tuning({}) == {
        "max_offsets_per_trigger": 1000,
        "trigger_interval": "1 second",
        "watermark_duration": "10 minutes",
    }
    assert _stream_tuning(
        {
            "DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER": "5000",
            "DATAFORGE_W8_TRIGGER_INTERVAL": "3 seconds",
            "DATAFORGE_W8_WATERMARK_DURATION": "2 minutes",
        }
    ) == {
        "max_offsets_per_trigger": 5000,
        "trigger_interval": "3 seconds",
        "watermark_duration": "2 minutes",
    }


def test_stream_tuning_rejects_invalid_values():
    import pytest

    with pytest.raises(ValueError, match="must be positive"):
        _stream_tuning({"DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER": "0"})
    with pytest.raises(ValueError, match="must be an integer"):
        _stream_tuning({"DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER": "many"})
    with pytest.raises(ValueError, match="non-empty"):
        _stream_tuning({"DATAFORGE_W8_TRIGGER_INTERVAL": "   "})
