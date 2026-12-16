package com.clickhouse.kafka.connect.source.model;

import java.util.Collection;
import java.util.List;

/** Reads the source table's metadata; the ClickHouse adapter implements it. */
public interface MetadataSource {

    /** The block settings the table rules check. */
    List<String> BLOCK_SETTINGS =
            List.of("enable_block_number_column", "enable_block_offset_column");

    /** Everything the table rules check, read at once; a missing table is a snapshot too. */
    TableSnapshot snapshot();

    /** The table's active parts, by partition and first block. */
    List<Part> activeParts();

    /** The sort key: each expression as the index names it, with its type. */
    List<List<String>> sortKey();

    /**
     * The index marks of {@code parts}, in key order: one per granule with rows, its first key over
     * {@code keyColumns} (a prefix of {@link #sortKey()}).
     */
    List<Mark> marks(Collection<Part> parts, List<List<String>> keyColumns);
}
