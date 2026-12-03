"""Named generator profiles and the immutable inputs that define them."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True, slots=True)
class ProfileSpec:
    """Counts and business dates for one deterministic synthetic dataset."""

    name: str
    orders: int
    customers: int
    products: int
    sellers: int
    start_date: date = date(2024, 1, 1)
    end_date: date = date(2025, 12, 31)
    duplicate_rate: float = 0.001
    item_counts: tuple[int, ...] = (2, 3, 4, 5, 6, 7, 8)
    item_probabilities: tuple[float, ...] = (0.04, 0.10, 0.20, 0.30, 0.20, 0.11, 0.05)

    def __post_init__(self) -> None:
        if min(self.orders, self.customers, self.products, self.sellers) < 1:
            raise ValueError("profile counts must all be positive")
        if self.sellers < 4:
            raise ValueError("at least four sellers are required for two hot and two marketplace sellers")
        if self.products < 3:
            raise ValueError("at least three products are required for the hot-seller profile")
        if self.end_date < self.start_date:
            raise ValueError("profile end_date must be on or after start_date")
        if len(self.item_counts) != len(self.item_probabilities):
            raise ValueError("item_counts and item_probabilities must have equal lengths")
        if any(value < 1 for value in self.item_counts):
            raise ValueError("every order must contain at least one item")
        if any(value < 0 for value in self.item_probabilities):
            raise ValueError("item probabilities cannot be negative")
        if abs(sum(self.item_probabilities) - 1.0) > 1e-9:
            raise ValueError("item probabilities must sum to 1")
        if not 0 <= self.duplicate_rate < 0.01:
            raise ValueError("duplicate_rate must be between 0 and 0.01")

    def as_dict(self) -> dict[str, object]:
        """Return a JSON-safe complete specification used in the manifest hash."""
        return {
            "name": self.name,
            "orders": self.orders,
            "customers": self.customers,
            "products": self.products,
            "sellers": self.sellers,
            "start_date": self.start_date.isoformat(),
            "end_date": self.end_date.isoformat(),
            "duplicate_rate": self.duplicate_rate,
            "item_counts": list(self.item_counts),
            "item_probabilities": list(self.item_probabilities),
        }


PROFILES: dict[str, ProfileSpec] = {
    "small": ProfileSpec(
        name="small", orders=3000, customers=300, products=60, sellers=6,
        start_date=date(2022, 1, 1), end_date=date(2022, 3, 31),
    ),
    "medium": ProfileSpec(name="medium", orders=60_000, customers=6_000,
                          products=100, sellers=12),
    "large": ProfileSpec(name="large", orders=4_000_000, customers=400_000,
                         products=5_000, sellers=50),
    "daily": ProfileSpec(name="daily", orders=5_472, customers=400_000,
                         products=5_000, sellers=50),
}
