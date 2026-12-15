package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** What the connector needs to know about the source table, without reading its rows. */
public interface MetadataSource {

    Optional<TableInfo> table();

    String databaseEngine();

    List<Column> columns();

    List<Part> activeParts();

    /** The table's own value of a MergeTree setting, else the server default. */
    Optional<String> mergeTreeSetting(String name);

    /**
     * Active merged parts that don't store both {@code _block_number} and {@code _block_offset}.
     */
    Set<String> partsWithoutBlockColumns();

    /** Columns that some active part doesn't store, so ClickHouse computes them on every read. */
    Set<String> columnsMissingFromSomeParts();
}
