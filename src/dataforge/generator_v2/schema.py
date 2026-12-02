"""Column order and validation metadata shared by generation and contracts."""

from __future__ import annotations

TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "geography": ("province_id", "province", "region"),
    "customers": ("customer_id", "signup_date", "province_id", "segment"),
    "customer_segments": ("customer_id", "segment", "valid_from", "valid_to"),
    "products": ("product_id", "category", "subcategory", "base_price", "unit_cogs"),
    "orders": ("order_id", "customer_id", "order_date", "province_id", "status"),
    "order_items": ("order_item_id", "order_id", "product_id", "quantity", "unit_price", "discount_pct"),
    "payments": ("payment_id", "order_id", "payment_date", "amount", "status", "method"),
    "shipments": ("shipment_id", "order_id", "ship_date", "delivery_date", "status", "carrier"),
    "returns": ("return_id", "order_item_id", "return_date", "refund_amount", "status"),
    "inventory": ("snapshot_date", "product_id", "quantity_in_stock", "reorder_point"),
    "weather_daily": ("province_id", "observation_date", "precipitation_mm", "temp_max_c", "source"),
    "sellers": ("seller_id", "seller_name"),
    "product_sellers": ("product_id", "seller_id", "is_primary"),
    "customer_changes": ("customer_id", "version", "segment", "province_id", "effective_from", "recorded_at"),
    "promotions": ("promotion_id", "promotion_name", "start_date", "end_date", "discount_pct"),
    "order_promotions": ("order_id", "promotion_id"),
    "shipment_items": ("shipment_id", "order_item_id"),
    "order_changes": ("change_seq", "order_id", "op", "status", "is_deleted", "updated_at", "recorded_at"),
}

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "geography": ("province_id",),
    "customers": ("customer_id",),
    "customer_segments": ("customer_id", "valid_from"),
    "products": ("product_id",),
    "orders": ("order_id",),
    "order_items": ("order_item_id",),
    "payments": ("payment_id",),
    "shipments": ("shipment_id",),
    "returns": ("return_id",),
    "inventory": ("snapshot_date", "product_id"),
    "weather_daily": ("province_id", "observation_date"),
    "sellers": ("seller_id",),
    "product_sellers": ("product_id", "seller_id"),
    "customer_changes": ("customer_id", "version"),
    "promotions": ("promotion_id",),
    "order_promotions": ("order_id", "promotion_id"),
    "shipment_items": ("shipment_id", "order_item_id"),
    "order_changes": ("change_seq",),
}

LOGICAL_TYPES: dict[str, dict[str, str]] = {
    "customers": {"signup_date": "date"},
    "customer_segments": {"valid_from": "date", "valid_to": "date"},
    "products": {"base_price": "number", "unit_cogs": "number"},
    "orders": {"order_date": "date"},
    "order_items": {"quantity": "integer", "unit_price": "number", "discount_pct": "number"},
    "payments": {"payment_date": "date", "amount": "number"},
    "shipments": {"ship_date": "date", "delivery_date": "date"},
    "returns": {"return_date": "date", "refund_amount": "number"},
    "inventory": {"snapshot_date": "date", "quantity_in_stock": "integer", "reorder_point": "integer"},
    "weather_daily": {"observation_date": "date", "precipitation_mm": "number", "temp_max_c": "number"},
    "product_sellers": {"is_primary": "boolean"},
    "customer_changes": {"version": "integer", "effective_from": "date", "recorded_at": "timestamp"},
    "promotions": {"start_date": "date", "end_date": "date", "discount_pct": "number"},
    "order_changes": {"change_seq": "integer", "is_deleted": "boolean", "updated_at": "timestamp", "recorded_at": "timestamp"},
}

NULLABLE_COLUMNS: dict[str, frozenset[str]] = {
    "customer_segments": frozenset({"valid_to"}),
    "shipments": frozenset({"delivery_date"}),
    "weather_daily": frozenset({"precipitation_mm", "temp_max_c"}),
}

ENUM_VALUES: dict[str, dict[str, tuple[str, ...]]] = {
    "geography": {"region": ("North", "Central", "South")},
    "customers": {"segment": ("Regular", "VIP", "Premium")},
    "customer_segments": {"segment": ("Regular", "VIP", "Premium")},
    "products": {"category": ("Fashion", "Footwear", "Accessories", "Beauty", "Home", "Electronics")},
    "orders": {"status": ("delivered", "cancelled", "processing")},
    "payments": {"status": ("failed", "success"), "method": ("card", "COD", "wallet", "bank_transfer")},
    "shipments": {"status": ("delivered",), "carrier": ("GHN", "GHTK", "Viettel Post", "J&T Express")},
    "returns": {"status": ("completed",)},
    "weather_daily": {"source": ("synthetic",)},
    "customer_changes": {"segment": ("Regular", "VIP", "Premium")},
    "order_changes": {"op": ("I", "U", "D"), "status": ("draft", "delivered", "cancelled", "processing")},
}

# (source columns, target table, target columns)
FOREIGN_KEYS: dict[str, tuple[tuple[tuple[str, ...], str, tuple[str, ...]], ...]] = {
    "customers": ((("province_id",), "geography", ("province_id",)),),
    "customer_segments": ((("customer_id",), "customers", ("customer_id",)),),
    "orders": ((("customer_id",), "customers", ("customer_id",)), (("province_id",), "geography", ("province_id",))),
    "order_items": ((("order_id",), "orders", ("order_id",)), (("product_id",), "products", ("product_id",))),
    "payments": ((("order_id",), "orders", ("order_id",)),),
    "shipments": ((("order_id",), "orders", ("order_id",)),),
    "returns": ((("order_item_id",), "order_items", ("order_item_id",)),),
    "inventory": ((("product_id",), "products", ("product_id",)),),
    "weather_daily": ((("province_id",), "geography", ("province_id",)),),
    "product_sellers": ((("product_id",), "products", ("product_id",)), (("seller_id",), "sellers", ("seller_id",))),
    "customer_changes": ((("customer_id",), "customers", ("customer_id",)), (("province_id",), "geography", ("province_id",))),
    "order_promotions": ((("order_id",), "orders", ("order_id",)), (("promotion_id",), "promotions", ("promotion_id",))),
    "shipment_items": ((("shipment_id",), "shipments", ("shipment_id",)), (("order_item_id",), "order_items", ("order_item_id",))),
}

STATIC_TABLES = frozenset({"geography", "customers", "products", "sellers", "product_sellers"})
COMMERCE_TABLES = tuple(TABLE_COLUMNS)
