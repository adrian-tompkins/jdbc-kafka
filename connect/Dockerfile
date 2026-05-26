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
# Pre-extracted on the host into this folder so we don't need unzip in the image.
COPY DatabricksJDBC.jar /usr/share/confluent-hub-components/debezium-connector-jdbc/DatabricksJDBC.jar

# jackson-module-scala_2.13-2.13.5.jar on the worker classpath conflicts with
# jackson-databind 2.14.2 under kafka-serde-tools. Hibernate's
# JacksonXmlFormatMapper auto-registers all Jackson modules and fails the version
# check. We don't use Kafka Streams' Scala interop, so remove it.
RUN rm -f /usr/share/java/kafka/jackson-module-scala_*.jar

USER appuser
