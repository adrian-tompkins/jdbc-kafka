#!/usr/bin/env bash
# Renders sink-config.json.template with values from ../.env and POSTs it to Kafka Connect.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/../.env"
TEMPLATE="${SCRIPT_DIR}/sink-config.json.template"
RENDERED="${SCRIPT_DIR}/sink-config.json"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: $ENV_FILE not found. Copy .env.example to .env and fill in DATABRICKS_TOKEN." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

for var in DATABRICKS_TOKEN DATABRICKS_HOST DATABRICKS_HTTP_PATH DATABRICKS_CATALOG DATABRICKS_SCHEMA DATABRICKS_TABLE; do
  if [[ -z "${!var:-}" ]]; then
    echo "ERROR: $var is not set in $ENV_FILE" >&2
    exit 1
  fi
done

envsubst < "$TEMPLATE" > "$RENDERED"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
until curl -fsS "$CONNECT_URL/" >/dev/null 2>&1; do
  sleep 2
done

echo "Deleting existing connector (ignore 404)..."
curl -s -o /dev/null -X DELETE "$CONNECT_URL/connectors/databricks-jdbc-sink" || true

echo "Registering connector..."
curl -fsS -X POST -H "Content-Type: application/json" \
  --data @"$RENDERED" \
  "$CONNECT_URL/connectors" | python3 -m json.tool

echo
echo "Status:"
sleep 2
curl -fsS "$CONNECT_URL/connectors/databricks-jdbc-sink/status" | python3 -m json.tool
