package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/** A column of the source table, with how its default is defined. */
public final class Column {

    private final String name;
    private final String type;
    private final String defaultKind;
    private final String defaultExpression;
    private final boolean inSortingKey;

    public Column(
            String name,
            String type,
            String defaultKind,
            String defaultExpression,
            boolean inSortingKey) {
        this.name = Objects.requireNonNull(name);
        this.type = Objects.requireNonNull(type);
        this.defaultKind = Objects.requireNonNull(defaultKind);
        this.defaultExpression = Objects.requireNonNull(defaultExpression);
        this.inSortingKey = inSortingKey;
    }

    public String name() {
        return name;
    }

    /** The ClickHouse type, e.g. {@code Nullable(Decimal(18, 4))}. */
    public String type() {
        return type;
    }

    /** {@code DEFAULT}, {@code MATERIALIZED}, {@code ALIAS}, {@code EPHEMERAL} or empty. */
    public String defaultKind() {
        return defaultKind;
    }

    public String defaultExpression() {
        return defaultExpression;
    }

    /**
     * Whether the connector reads and sends this column: stored ones, as {@code SELECT *} returns
     * them; not MATERIALIZED, ALIAS or EPHEMERAL.
     */
    public boolean isSelected() {
        return defaultKind.isEmpty() || defaultKind.equals("DEFAULT");
    }

    /** Whether the sort key uses this column, alone or inside an expression. */
    public boolean inSortingKey() {
        return inSortingKey;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof Column)) {
            return false;
        }
        Column other = (Column) o;
        return name.equals(other.name)
                && type.equals(other.type)
                && defaultKind.equals(other.defaultKind)
                && defaultExpression.equals(other.defaultExpression)
                && inSortingKey == other.inSortingKey;
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type, defaultKind, defaultExpression, inSortingKey);
    }

    @Override
    public String toString() {
        return name + " " + type;
    }
}
