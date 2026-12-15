package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/** The source table as {@code system.tables} describes it. */
public final class TableInfo {

    private final String engine;
    private final String engineFull;
    private final String sortingKey;
    private final String uuid;

    public TableInfo(String engine, String engineFull, String sortingKey, String uuid) {
        this.engine = Objects.requireNonNull(engine);
        this.engineFull = Objects.requireNonNull(engineFull);
        this.sortingKey = Objects.requireNonNull(sortingKey);
        this.uuid = Objects.requireNonNull(uuid);
    }

    public String engine() {
        return engine;
    }

    /** The full engine clause, including its {@code SETTINGS}. */
    public String engineFull() {
        return engineFull;
    }

    /** The sort key as ClickHouse prints it, e.g. {@code "tenant, ts"}; empty for no key. */
    public String sortingKey() {
        return sortingKey;
    }

    public String uuid() {
        return uuid;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof TableInfo)) {
            return false;
        }
        TableInfo other = (TableInfo) o;
        return engine.equals(other.engine)
                && engineFull.equals(other.engineFull)
                && sortingKey.equals(other.sortingKey)
                && uuid.equals(other.uuid);
    }

    @Override
    public int hashCode() {
        return Objects.hash(engine, engineFull, sortingKey, uuid);
    }

    @Override
    public String toString() {
        return engine + " ORDER BY (" + sortingKey + ")";
    }
}
