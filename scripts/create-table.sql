-- Run on the FEVM workspace (Serverless warehouse) before starting the stack.
-- The generic Hibernate dialect can't auto-create tables in Databricks reliably,
-- so we pre-create the target as a Delta table matching the producer's schema.

CREATE SCHEMA IF NOT EXISTS adrian_demo_catalog.kafka_connect_test;

CREATE TABLE IF NOT EXISTS adrian_demo_catalog.kafka_connect_test.orders_raw (
  id          BIGINT,
  customer    STRING,
  product     STRING,
  quantity    INT,
  price       DOUBLE,
  created_at  STRING
) USING DELTA;
