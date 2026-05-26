# jdbc-kafka

Local Docker stack: Python producer → Kafka → Kafka Connect → Databricks (JDBC) with **native upsert via MERGE INTO**.
Verified end-to-end against the `fevm` profile workspace (`fevm-adrian-demo.cloud.databricks.com`), landing into
`adrian_demo_catalog.kafka_connect_test.orders_raw` keyed by `id`.

The Debezium JDBC sink does the MERGE in-process. There is no downstream batch / silver job — a custom
`DatabricksDatabaseDialect` (under `dialect/`) generates Databricks-flavored `MERGE INTO` SQL for each batch.

## One-time setup

1. Generate a Databricks PAT on the FEVM workspace and put it in `.env`:
   ```sh
   cp .env.example .env
   # paste DATABRICKS_TOKEN
   ```
2. Pre-create the Delta target table (the JDBC sink can't auto-create on Databricks via Hibernate):
   ```sh
   databricks --profile fevm api post /api/2.0/sql/statements \
     --json '{"warehouse_id":"243e1f3cb117a279","statement":"'"$(tr '\n' ' ' < scripts/create-table.sql)"'","wait_timeout":"30s"}'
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

Verify rows landing (count should equal distinct ids — upsert keeps the table keyed):

```sh
databricks --profile fevm api post /api/2.0/sql/statements \
  --json '{"warehouse_id":"243e1f3cb117a279","statement":"SELECT COUNT(*), COUNT(DISTINCT id) FROM adrian_demo_catalog.kafka_connect_test.orders_raw","wait_timeout":"30s"}'
```

## Data flow

```
producer → kafka → kafka-connect (Debezium JDBC sink + custom DatabricksDatabaseDialect)
                                             ↓
                                  MERGE INTO orders_raw  (keyed by id)
```

The custom dialect emits SQL of the form:

```sql
MERGE INTO kafka_connect_test.orders_raw AS t
USING (SELECT ? AS id, ? AS customer, ? AS product, ? AS quantity, ? AS price, ? AS created_at) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET t.customer = s.customer, t.product = s.product, ...
WHEN NOT MATCHED THEN INSERT (...) VALUES (...)
```

## What's in the box

- `docker-compose.yml` — Zookeeper, Kafka, Kafka Connect (custom build, heap capped at 768M for Colima fit), Python producer.
- `connect/Dockerfile` — multi-stage. Stage 1 builds the dialect jar from `dialect/` using `maven:3.9-eclipse-temurin-11` and the internal Maven proxy. Stage 2: `cp-kafka-connect:7.6.0` + Debezium JDBC sink 2.5.4 + official Databricks JDBC driver + the dialect jar. Also removes `jackson-module-scala_2.13` from the worker classpath.
- `dialect/` — Maven project for the custom Debezium `DatabaseDialect`:
  - `DatabricksHibernateDialect` (subclasses `HSQLDialect` as a marker so we can be selected without intercepting other HSQL usage)
  - `DatabricksDatabaseDialect` (`extends GeneralDatabaseDialect`, overrides `getUpsertStatement` to emit Databricks `MERGE INTO`)
  - `DatabricksDatabaseDialect$Provider` registered via `META-INF/services/io.debezium.connector.jdbc.dialect.DatabaseDialectProvider`
- `producer/producer.py` — emits schema-aware JSON order events to `events.orders`.
- `scripts/sink-config.json.template` — Debezium JDBC sink config; `insert.mode=upsert`, `primary.key.mode=record_value`, `primary.key.fields=id`, `hibernate.dialect=com.example.dbz.DatabricksHibernateDialect`.
- `scripts/register-sink.sh` — renders + POSTs the connector config to Connect REST.
- `scripts/create-table.sql` — DDL for the Delta target.

## Gotchas discovered the hard way

- **Public artifact repos are null-routed** by `/etc/hosts` (corp policy). Use:
  - PyPI: `https://pypi-proxy.cloud.databricks.com/simple/`
  - Maven: `https://maven-proxy.cloud.databricks.com` (also used by Maven inside the dialect builder stage via `dialect/settings.xml`)
- **Databricks JDBC driver source matters.** Use the official Simba zip from
  `https://databricks-bi-artifacts.s3...`, not the Maven Central `com.databricks:databricks-jdbc:*-oss` —
  the OSS one throws `Not implemented in DatabricksConnection - commit()` because it doesn't implement transactions.
- **Hibernate dialect.** A custom one (subclassing `HSQLDialect`) is necessary to provide a stable marker
  for the Debezium `DatabaseDialectProvider.supports()` check. Plain HSQL works for the JDBC connection
  bootstrap but isn't distinguishable.
- **Jackson-Scala module conflict.** Worker classpath includes `jackson-module-scala_2.13-2.13.5.jar`
  (for Kafka Streams Scala interop) but `jackson-databind-2.14.2.jar` ships under kafka-serde-tools. Hibernate's
  `JacksonXmlFormatMapper` auto-registers all Jackson modules and crashes the version check. The Dockerfile
  deletes the Scala module — we don't use it.
- **Java target version.** Connect runs on Java 11. The dialect jar must target Java 11 (class file v55).
  Compiling against Java 17 produces a class file Connect can't load (`UnsupportedClassVersionError`).
- **Autocommit/transactions.** `hibernate.connection.autocommit=true` and `provider_disables_autocommit=true`
  required — Databricks JDBC tolerates `commit()` only when autocommit is on at the connection level.
- **schema.evolution=none, autocreate=false.** The dialect doesn't implement Databricks-flavored DDL —
  pre-create tables. Add columns/types live? Drop, recreate, replay.
- **Colima memory.** Default Colima VM is 1.9 GB total. Connect heap capped at 768M (`KAFKA_HEAP_OPTS`)
  to leave room for off-heap Arrow allocations from the Databricks driver.

## Tear down

```sh
docker compose down -v
```
