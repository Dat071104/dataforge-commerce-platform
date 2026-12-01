from __future__ import annotations

from hypothesis import settings


def pytest_configure() -> None:
    settings.register_profile(
        "dataforge-properties",
        derandomize=True,
        deadline=None,
        max_examples=50,
    )
    settings.load_profile("dataforge-properties")
