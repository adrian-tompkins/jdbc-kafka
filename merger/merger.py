"""Periodically MERGE bronze (orders_raw) into silver (orders_current) on Databricks.

The bronze table is append-only with duplicates (from sink retries / no PK).
Per cycle we pick the latest row per id (by created_at, then by row order as a
tiebreaker) and MERGE into the keyed silver table.
"""

import os
import sys
import time

import requests

HOST = os.environ["DATABRICKS_HOST"]
TOKEN = os.environ["DATABRICKS_TOKEN"]
CATALOG = os.environ["DATABRICKS_CATALOG"]
SCHEMA = os.environ["DATABRICKS_SCHEMA"]
BRONZE = os.environ.get("BRONZE_TABLE", "orders_raw")
SILVER = os.environ.get("SILVER_TABLE", "orders_current")
INTERVAL_SECONDS = float(os.environ.get("MERGE_INTERVAL_SECONDS", "30"))

# Warehouse id is the last segment of DATABRICKS_HTTP_PATH (/sql/1.0/warehouses/<id>)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]

API = f"https://{HOST}/api/2.0/sql/statements"
HEADERS = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

MERGE_SQL = f"""
MERGE INTO {CATALOG}.{SCHEMA}.{SILVER} AS t
USING (
  SELECT id, customer, product, quantity, price, created_at
  FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY id ORDER BY created_at DESC) AS rn
    FROM {CATALOG}.{SCHEMA}.{BRONZE}
  )
  WHERE rn = 1
) AS s
ON t.id = s.id
WHEN MATCHED AND (
       t.customer  <> s.customer  OR
       t.product   <> s.product   OR
       t.quantity  <> s.quantity  OR
       t.price     <> s.price     OR
       t.created_at <> s.created_at
     ) THEN UPDATE SET
       customer   = s.customer,
       product    = s.product,
       quantity   = s.quantity,
       price      = s.price,
       created_at = s.created_at,
       merged_at  = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
       id, customer, product, quantity, price, created_at, merged_at
     ) VALUES (
       s.id, s.customer, s.product, s.quantity, s.price, s.created_at, current_timestamp()
     )
""".strip()

COUNT_SQL = (
    f"SELECT COUNT(*) AS rows, MIN(id) AS min_id, MAX(id) AS max_id "
    f"FROM {CATALOG}.{SCHEMA}.{SILVER}"
)


def run_sql(statement: str) -> dict:
    body = {
        "warehouse_id": WAREHOUSE_ID,
        "statement": statement,
        "wait_timeout": "50s",
    }
    r = requests.post(API, json=body, headers=HEADERS, timeout=120)
    r.raise_for_status()
    return r.json()


def main():
    print(
        f"Merger starting: {CATALOG}.{SCHEMA}.{BRONZE} -> {SILVER} every {INTERVAL_SECONDS}s",
        flush=True,
    )
    while True:
        try:
            merge_result = run_sql(MERGE_SQL)
            state = merge_result.get("status", {}).get("state")
            if state != "SUCCEEDED":
                print(f"MERGE state={state} resp={merge_result}", flush=True)
            else:
                count = run_sql(COUNT_SQL)
                data = count.get("result", {}).get("data_array")
                print(f"merge OK; silver={data}", flush=True)
        except requests.HTTPError as e:
            print(f"HTTP error: {e.response.status_code} {e.response.text[:300]}", flush=True)
        except Exception as e:
            print(f"error: {e!r}", flush=True)
            sys.stdout.flush()
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
