package com.example.dbz;

import org.hibernate.dialect.HSQLDialect;

// Marker Hibernate dialect: HSQL is ANSI-clean enough for INSERTs against Databricks
// (and avoids the Postgres dialect's CURRENT_SETTING bootstrap calls). Subclassing
// lets DatabricksDatabaseDialect.Provider distinguish "this is a Databricks connection"
// from any other HSQL usage on the same Connect worker.
public class DatabricksHibernateDialect extends HSQLDialect {
    public DatabricksHibernateDialect() {
        super();
    }
}
