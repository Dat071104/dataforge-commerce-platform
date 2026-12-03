"""The HR extension boundary is documented but intentionally unimplemented."""

from __future__ import annotations


def raise_not_implemented() -> None:
    raise NotImplementedError(
        "HR generation is not implemented; see docs/generator_v2.md#hr-extension-interface"
    )
