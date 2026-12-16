package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * What the table rules need to know about the source table, read in one go at start: the table, its
 * database's engine, the block settings in effect, its columns, and which active parts lack the
 * block columns or some table column.
 */
public final class TableSnapshot {

    private final String name;
    private final TableInfo table;
    private final String databaseEngine;
    private final Map<String, String> settings;
    private final List<Column> columns;
    private final Set<String> legacyParts;
    private final Set<String> columnsMissingFromSomeParts;

    private TableSnapshot(
            String name,
            TableInfo table,
            String databaseEngine,
            Map<String, String> settings,
            List<Column> columns,
            Set<String> legacyParts,
            Set<String> columnsMissingFromSomeParts) {
        this.name = Objects.requireNonNull(name);
        this.table = table;
        this.databaseEngine = Objects.requireNonNull(databaseEngine);
        this.settings = Map.copyOf(settings);
        this.columns = List.copyOf(columns);
        this.legacyParts = Set.copyOf(legacyParts);
        this.columnsMissingFromSomeParts = Set.copyOf(columnsMissingFromSomeParts);
    }

    /** A table that doesn't exist. */
    public static TableSnapshot missing(String name) {
        return new TableSnapshot(name, null, "", Map.of(), List.of(), Set.of(), Set.of());
    }

    /**
     * @param name {@code database.table}, as messages show it
     * @param settings the effective value of each MergeTree setting the rules ask about: the
     *     table's own, else the server default
     */
    public static TableSnapshot of(
            String name,
            TableInfo table,
            String databaseEngine,
            Map<String, String> settings,
            List<Column> columns,
            Set<String> legacyParts,
            Set<String> columnsMissingFromSomeParts) {
        return new TableSnapshot(
                name,
                Objects.requireNonNull(table),
                databaseEngine,
                settings,
                columns,
                legacyParts,
                columnsMissingFromSomeParts);
    }

    public String name() {
        return name;
    }

    public Optional<TableInfo> table() {
        return Optional.ofNullable(table);
    }

    public String databaseEngine() {
        return databaseEngine;
    }

    public Optional<String> setting(String setting) {
        return Optional.ofNullable(settings.get(setting));
    }

    /** In table order. */
    public List<Column> columns() {
        return columns;
    }

    /** Active parts with level > 0 that don't store both block columns. */
    public Set<String> legacyParts() {
        return legacyParts;
    }

    /** Columns that some active part doesn't store (ClickHouse computes them on read). */
    public Set<String> columnsMissingFromSomeParts() {
        return columnsMissingFromSomeParts;
    }
}
