-- BigLake Delta Lake external table template for the streaming CDC lakehouse.
-- Required placeholders: ${PROJECT_ID}, ${BUCKET}, ${REGION}, ${CONNECTION_ID}.
-- Render with private runtime values only; never commit rendered SQL.
-- URIs must point at each Delta table root directory without a trailing wildcard.

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_bronze.orders_cdc`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/bronze/orders_cdc']
);

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_bronze.customers_cdc`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/bronze/customers_cdc']
);

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_silver.orders`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/silver/orders']
);

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_silver.dim_customer_scd2`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/silver/dim_customer_scd2']
);
