package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/** A finished statement {@code system.query_log} names the source table in. */
public final class LoggedStatement {

    private final String query;
    private final String currentDatabase;

    /**
     * @param currentDatabase the session's database, which an unqualified table name is in
     */
    public LoggedStatement(String query, String currentDatabase) {
        this.query = Objects.requireNonNull(query, "query");
        this.currentDatabase = Objects.requireNonNull(currentDatabase, "currentDatabase");
    }

    public String query() {
        return query;
    }

    public String currentDatabase() {
        return currentDatabase;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LoggedStatement
                && query.equals(((LoggedStatement) o).query)
                && currentDatabase.equals(((LoggedStatement) o).currentDatabase);
    }

    @Override
    public int hashCode() {
        return Objects.hash(query, currentDatabase);
    }

    @Override
    public String toString() {
        return query;
    }
}
