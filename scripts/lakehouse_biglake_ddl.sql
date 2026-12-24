-- BigLake Delta Lake external table template for the isolated lakehouse spike.
-- Required placeholders: ${PROJECT_ID}, ${BUCKET}, ${REGION}, ${CONNECTION_ID}.
-- Rendered with private runtime values only; never commit rendered SQL.

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_silver.orders_ext`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/silver/orders']
);

CREATE OR REPLACE EXTERNAL TABLE `${PROJECT_ID}.lakehouse_silver.type_probe_ext`
WITH CONNECTION `${PROJECT_ID}.${REGION}.${CONNECTION_ID}`
OPTIONS (
  format = 'DELTA_LAKE',
  uris = ['gs://${BUCKET}/delta/silver/type_probe']
);
