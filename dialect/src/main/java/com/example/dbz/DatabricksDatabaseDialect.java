package com.example.dbz;

import io.debezium.connector.jdbc.JdbcSinkConnectorConfig;
import io.debezium.connector.jdbc.SinkRecordDescriptor;
import io.debezium.connector.jdbc.dialect.DatabaseDialect;
import io.debezium.connector.jdbc.dialect.DatabaseDialectProvider;
import io.debezium.connector.jdbc.dialect.GeneralDatabaseDialect;
import io.debezium.connector.jdbc.relational.TableDescriptor;
import org.hibernate.SessionFactory;
import org.hibernate.dialect.Dialect;

import java.util.List;

// Debezium JDBC sink dialect that emits Databricks MERGE INTO for upserts.
// Selected when the Hibernate dialect is DatabricksHibernateDialect.
public class DatabricksDatabaseDialect extends GeneralDatabaseDialect {

    private DatabricksDatabaseDialect(JdbcSinkConnectorConfig config, SessionFactory sessionFactory) {
        super(config, sessionFactory);
    }

    @Override
    public String getUpsertStatement(TableDescriptor table, SinkRecordDescriptor record) {
        final String qualified = getQualifiedTableName(table.getId());
        final List<String> keyFields = record.getKeyFieldNames();
        final List<String> nonKeyFields = record.getNonKeyFieldNames();

        StringBuilder sb = new StringBuilder();
        sb.append("MERGE INTO ").append(qualified).append(" AS t USING (SELECT ");
        appendBindings(sb, keyFields, nonKeyFields, record);
        sb.append(") AS s ON ");
        appendOnClause(sb, keyFields, record);

        if (!nonKeyFields.isEmpty()) {
            sb.append(" WHEN MATCHED THEN UPDATE SET ");
            appendSetClause(sb, nonKeyFields, record);
        }

        sb.append(" WHEN NOT MATCHED THEN INSERT (");
        appendColumnList(sb, keyFields, nonKeyFields, record);
        sb.append(") VALUES (");
        appendSourceColumnList(sb, keyFields, nonKeyFields, record);
        sb.append(")");
        return sb.toString();
    }

    private void appendBindings(StringBuilder sb, List<String> keys, List<String> nonKeys, SinkRecordDescriptor record) {
        boolean first = true;
        for (String f : keys) {
            if (!first) sb.append(", ");
            sb.append("? AS ").append(columnNameFromField(f, record));
            first = false;
        }
        for (String f : nonKeys) {
            if (!first) sb.append(", ");
            sb.append("? AS ").append(columnNameFromField(f, record));
            first = false;
        }
    }

    private void appendOnClause(StringBuilder sb, List<String> keys, SinkRecordDescriptor record) {
        boolean first = true;
        for (String f : keys) {
            String col = columnNameFromField(f, record);
            if (!first) sb.append(" AND ");
            sb.append("t.").append(col).append(" = s.").append(col);
            first = false;
        }
    }

    private void appendSetClause(StringBuilder sb, List<String> nonKeys, SinkRecordDescriptor record) {
        boolean first = true;
        for (String f : nonKeys) {
            String col = columnNameFromField(f, record);
            if (!first) sb.append(", ");
            sb.append("t.").append(col).append(" = s.").append(col);
            first = false;
        }
    }

    private void appendColumnList(StringBuilder sb, List<String> keys, List<String> nonKeys, SinkRecordDescriptor record) {
        boolean first = true;
        for (String f : keys) {
            if (!first) sb.append(", ");
            sb.append(columnNameFromField(f, record));
            first = false;
        }
        for (String f : nonKeys) {
            if (!first) sb.append(", ");
            sb.append(columnNameFromField(f, record));
            first = false;
        }
    }

    private void appendSourceColumnList(StringBuilder sb, List<String> keys, List<String> nonKeys, SinkRecordDescriptor record) {
        boolean first = true;
        for (String f : keys) {
            if (!first) sb.append(", ");
            sb.append("s.").append(columnNameFromField(f, record));
            first = false;
        }
        for (String f : nonKeys) {
            if (!first) sb.append(", ");
            sb.append("s.").append(columnNameFromField(f, record));
            first = false;
        }
    }

    public static class Provider implements DatabaseDialectProvider {
        @Override
        public boolean supports(Dialect dialect) {
            return dialect instanceof DatabricksHibernateDialect;
        }

        @Override
        public Class<?> name() {
            return DatabricksDatabaseDialect.class;
        }

        @Override
        public DatabaseDialect instantiate(JdbcSinkConnectorConfig config, SessionFactory sessionFactory) {
            return new DatabricksDatabaseDialect(config, sessionFactory);
        }
    }
}
