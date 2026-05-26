# jdbc-kafka

Local Docker stack: Python producer → Kafka → Kafka Connect → Databricks (JDBC). Verified working end-to-end against
the `fevm` profile workspace (`fevm-adrian-demo.cloud.databricks.com`), landing into
`adrian_demo_catalog.kafka_connect_test.orders_raw`.

## One-time setup

1. Generate a Databricks PAT on the FEVM workspace and put it in `.env`:
   ```sh
   cp .env.example .env
   # paste DATABRICKS_TOKEN
   ```
2. Pre-create the Delta target tables (the JDBC sink can't auto-create on Databricks via Hibernate):
   ```sh
   for f in scripts/create-table.sql scripts/create-silver-table.sql; do
     databricks --profile fevm api post /api/2.0/sql/statements \
       --json '{"warehouse_id":"243e1f3cb117a279","statement":"'"$(tr '\n' ' ' < $f)"'","wait_timeout":"30s"}'
   done
   ```
3. Download the Databricks JDBC driver jar (~38 MB, gitignored). The Dockerfile expects `connect/DatabricksJDBC.jar`:
   ```sh
   curl -fsSL -o /tmp/DatabricksJDBC.zip \
     https://databricks-bi-artifacts.s3.us-east-2.amazonaws.com/simbaspark-drivers/jdbc/3.3.3/DatabricksJDBC-3.3.3.zip
   unzip -j /tmp/DatabricksJDBC.zip "*/DatabricksJDBC.jar" -d connect/
   ```

## Run

```sh
docker compose up -d --build
./scripts/register-sink.sh
docker compose logs -f connect
```

Verify rows landing:

```sh
# Bronze (append-only, has duplicates from sink retries since there's no PK):
databricks --profile fevm api post /api/2.0/sql/statements \
  --json '{"warehouse_id":"243e1f3cb117a279","statement":"SELECT COUNT(*), MAX(id) FROM adrian_demo_catalog.kafka_connect_test.orders_raw","wait_timeout":"30s"}'

# Silver (current-state, deduped by id):
databricks --profile fevm api post /api/2.0/sql/statements \
  --json '{"warehouse_id":"243e1f3cb117a279","statement":"SELECT COUNT(*), COUNT(DISTINCT id), MAX(id) FROM adrian_demo_catalog.kafka_connect_test.orders_current","wait_timeout":"30s"}'
```

## Data flow

```
producer → kafka → kafka-connect (Debezium JDBC sink) → orders_raw  (bronze, append-only)
                                                            ↓
                                            merger (MERGE INTO every 30s, dedupe by id)
                                                            ↓
                                                       orders_current  (silver, keyed by id)
```

## What's in the box

- `docker-compose.yml` — Zookeeper, Kafka, Kafka Connect (custom build, heap capped at 768M for Colima fit), Python producer, Python merger.
- `connect/Dockerfile` — `cp-kafka-connect:7.6.0` + Debezium JDBC sink 2.5.4.Final (from `maven-proxy.cloud.databricks.com`) + official Databricks JDBC driver `DatabricksJDBC.jar`. Also removes `jackson-module-scala_2.13` from the worker classpath (see below).
- `producer/producer.py` — emits schema-aware JSON order events to `events.orders`.
- `merger/merger.py` — calls the Databricks SQL Statements API every 30s to `MERGE INTO orders_current` from `orders_raw`, deduplicating by `id` and keeping the latest `created_at`. Idempotent; safe to restart.
- `scripts/sink-config.json.template` — Debezium JDBC sink config; rendered with envsubst.
- `scripts/register-sink.sh` — renders + POSTs the connector config to Connect REST.
- `scripts/create-table.sql` — DDL for the bronze Delta table.
- `scripts/create-silver-table.sql` — DDL for the silver `orders_current` table.

## Gotchas discovered the hard way

- **Public artifact repos are null-routed** by `/etc/hosts` (corp policy). Use:
  - PyPI: `https://pypi-proxy.cloud.databricks.com/simple/`
  - Maven: `https://maven-proxy.cloud.databricks.com`
- **Databricks JDBC driver source matters.** Use the official Simba-based zip from
  `https://databricks-bi-artifacts.s3...`, not the Maven Central `com.databricks:databricks-jdbc:*-oss` —
  the OSS one throws `Not implemented in DatabricksConnection - commit()` because it doesn't implement transactions.
- **Hibernate dialect.** Must be `org.hibernate.dialect.HSQLDialect`. PostgreSQLDialect fires Postgres-only
  `CURRENT_SETTING()` calls; the abstract `Dialect` class can't be instantiated; MySQL/SQL Server dialects do their
  own thing too. HSQL is the most ANSI-INSERT-friendly built-in.
- **Jackson-Scala module conflict.** Worker classpath includes `jackson-module-scala_2.13-2.13.5.jar` (for Kafka Streams Scala interop)
  but `jackson-databind-2.14.2.jar` ships under kafka-serde-tools. Hibernate's `JacksonXmlFormatMapper` auto-registers all
  modules and crashes the version check. The Dockerfile deletes the Scala module — we don't use it.
- **Transactions.** Databricks JDBC technically supports `commit()` on the official driver but Hibernate still tries to
  open transactions. We set `hibernate.connection.autocommit=true` and `provider_disables_autocommit=true` to keep things on the rails.
- **Insert-only, no PK.** With a non-native dialect we can't generate `MERGE`. Use `insert.mode=insert`,
  `primary.key.mode=none`, `schema.evolution=none`. Pre-create the table. Run a downstream `MERGE INTO`
  job for current-state silver/gold.
- **Colima memory.** Default Colima VM is 1.9 GB total. Connect heap capped at 768M (`KAFKA_HEAP_OPTS`)
  to leave room for off-heap Arrow allocations from the Databricks driver. If you bump batch.size or table count,
  consider `colima stop && colima start --memory 8`.

## Tear down

```sh
docker compose down -v
```
