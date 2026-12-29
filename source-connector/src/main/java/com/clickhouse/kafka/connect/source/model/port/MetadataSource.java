package com.clickhouse.kafka.connect.source.model.port;

import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.Collection;
import java.util.List;

/** Reads the source table's metadata; the ClickHouse adapter implements it. */
public interface MetadataSource {

    /** The block settings the table rules check. */
    List<String> BLOCK_SETTINGS =
            List.of("enable_block_number_column", "enable_block_offset_column");

    /** Everything the table rules check, read at once; a missing table is a snapshot too. */
    TableSnapshot snapshot();

    /**
     * What the running checks read again each cycle: the table, its database's engine and its block
     * settings, without its columns or parts (their lists are empty).
     */
    TableSnapshot eligibility();

    /** The table's active parts, by partition and first block. */
    List<Part> activeParts();

    /** How many rows of {@code partition} carry block number {@code block} now. */
    long rowsInBlock(String partition, long block);

    /** The sort key: each expression as the index names it, with its type. */
    List<List<String>> sortKey();

    /**
     * The index marks of {@code parts}, in key order: one per granule with rows, with its first key
     * over the first {@code keyColumns} columns of {@link #sortKey()}.
     */
    List<Mark> marks(Collection<Part> parts, int keyColumns);
}
