-- Current-state (silver) table. The merger container deduplicates the bronze
-- append-only stream into this, keyed by id, keeping the latest record per id.

CREATE TABLE IF NOT EXISTS adrian_demo_catalog.kafka_connect_test.orders_current (
  id          BIGINT,
  customer    STRING,
  product     STRING,
  quantity    INT,
  price       DOUBLE,
  created_at  STRING,
  merged_at   TIMESTAMP
) USING DELTA;
