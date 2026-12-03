"""Regressions for recorded transport replay without any live cloud calls."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from google.api_core.exceptions import NotFound


def test_missing_recorded_object_fails_before_upload_or_provenance_change() -> None:
    path = Path(__file__).parents[2] / "scripts/m4_updated_at.py"
    spec = importlib.util.spec_from_file_location("m4_transport_regression", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    class MissingBlob:
        uploads = 0

        def reload(self) -> None:
            raise NotFound("recorded object is absent")

        def upload_from_string(self, *_args, **_kwargs) -> None:
            self.uploads += 1

    original = {"generation": "123", "created": "2026-12-03T00:00:00+00:00"}
    saved = dict(original)
    blob = MissingBlob()
    with pytest.raises(ValueError, match="refusing recreation"):
        module.verify_recorded_object(blob, original, b"original bytes")
    assert blob.uploads == 0
    assert original == saved
