# ---- Stage 1: build the custom Debezium dialect jar from ../dialect ----
FROM maven:3.9-eclipse-temurin-11 AS dialect-builder

WORKDIR /build
# Internal Maven mirror for the build itself (repo1.maven.org is null-routed by corp /etc/hosts).
COPY dialect/settings.xml /root/.m2/settings.xml
COPY dialect/pom.xml .
COPY dialect/src ./src
RUN mvn -B -q -DskipTests package


# ---- Stage 2: Kafka Connect with Debezium JDBC sink + Databricks JDBC driver + custom dialect ----
FROM confluentinc/cp-kafka-connect:7.6.0

USER root

ARG DEBEZIUM_VERSION=2.5.4.Final
# Internal Maven mirror — repo1.maven.org is null-routed by corp /etc/hosts.
ARG MAVEN_BASE=https://maven-proxy.cloud.databricks.com

# Debezium JDBC sink plugin tarball extracts into ./debezium-connector-jdbc/ with all
# jars at the top level (no lib/ subdir).
RUN curl -fsSL -o /tmp/debezium-jdbc.tar.gz \
      "${MAVEN_BASE}/io/debezium/debezium-connector-jdbc/${DEBEZIUM_VERSION}/debezium-connector-jdbc-${DEBEZIUM_VERSION}-plugin.tar.gz" \
    && tar -xzf /tmp/debezium-jdbc.tar.gz -C /usr/share/confluent-hub-components/ \
    && rm /tmp/debezium-jdbc.tar.gz

# Official Databricks JDBC driver from https://www.databricks.com/spark/jdbc-drivers-download
# Pre-extracted on the host into connect/ so we don't need unzip in the image.
COPY connect/DatabricksJDBC.jar /usr/share/confluent-hub-components/debezium-connector-jdbc/DatabricksJDBC.jar

# Our custom Hibernate + Debezium dialect, providing native Databricks MERGE INTO for upserts.
COPY --from=dialect-builder /build/target/databricks-dialect-*.jar \
     /usr/share/confluent-hub-components/debezium-connector-jdbc/databricks-dialect.jar

# jackson-module-scala_2.13-2.13.5.jar on the worker classpath conflicts with
# jackson-databind 2.14.2 under kafka-serde-tools. Hibernate's
# JacksonXmlFormatMapper auto-registers all Jackson modules and fails the version
# check. We don't use Kafka Streams' Scala interop, so remove it.
RUN rm -f /usr/share/java/kafka/jackson-module-scala_*.jar

USER appuser
