CREATE TABLE IF NOT EXISTS raw.sellers (
  seller_id TEXT PRIMARY KEY,
  seller_name TEXT NOT NULL CHECK (length(btrim(seller_name)) > 0)
);

CREATE TABLE IF NOT EXISTS raw.product_sellers (
  product_id TEXT NOT NULL REFERENCES raw.products(product_id),
  seller_id TEXT NOT NULL REFERENCES raw.sellers(seller_id),
  is_primary BOOLEAN NOT NULL,
  PRIMARY KEY (product_id, seller_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS product_sellers_one_primary_idx
  ON raw.product_sellers(product_id) WHERE is_primary;

CREATE TABLE IF NOT EXISTS raw.customer_changes (
  customer_id TEXT NOT NULL REFERENCES raw.customers(customer_id),
  version INTEGER NOT NULL CHECK (version > 0),
  segment TEXT NOT NULL CHECK (segment IN ('Regular', 'VIP', 'Premium')),
  province_id TEXT NOT NULL REFERENCES raw.geography(province_id),
  effective_from DATE NOT NULL,
  recorded_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (customer_id, version)
);

CREATE TABLE IF NOT EXISTS raw.promotions (
  promotion_id TEXT PRIMARY KEY,
  promotion_name TEXT NOT NULL CHECK (length(btrim(promotion_name)) > 0),
  start_date DATE NOT NULL,
  end_date DATE NOT NULL,
  discount_pct NUMERIC(8,4) NOT NULL CHECK (discount_pct >= 0 AND discount_pct <= 1),
  CHECK (end_date >= start_date)
);

CREATE TABLE IF NOT EXISTS raw.order_promotions (
  order_id TEXT NOT NULL REFERENCES raw.orders(order_id),
  promotion_id TEXT NOT NULL REFERENCES raw.promotions(promotion_id),
  PRIMARY KEY (order_id, promotion_id)
);

CREATE TABLE IF NOT EXISTS raw.shipment_items (
  shipment_id TEXT NOT NULL REFERENCES raw.shipments(shipment_id),
  order_item_id TEXT NOT NULL REFERENCES raw.order_items(order_item_id),
  PRIMARY KEY (shipment_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS raw.order_changes (
  change_seq BIGINT PRIMARY KEY CHECK (change_seq > 0),
  order_id TEXT NOT NULL,
  op TEXT NOT NULL CHECK (op IN ('I', 'U', 'D')),
  status TEXT NOT NULL CHECK (status IN ('draft', 'delivered', 'cancelled', 'processing')),
  is_deleted BOOLEAN NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  recorded_at TIMESTAMPTZ NOT NULL,
  CHECK (recorded_at >= updated_at),
  CHECK (op <> 'D' OR is_deleted)
);
