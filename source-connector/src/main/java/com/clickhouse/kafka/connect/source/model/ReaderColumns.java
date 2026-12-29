package com.clickhouse.kafka.connect.source.model;

import java.util.Set;

/**
 * Column names the unit reader uses besides the table's own: the result columns it adds, the alias
 * of {@code system.parts}, and the ClickHouse virtual columns it reads. A table column with one of
 * these names is refused, since it would be confused with them.
 */
public final class ReaderColumns {

    /** The row's partition id. */
    public static final String PARTITION = "__p";

    /** The row's block number. */
    public static final String BLOCK = "__b";

    /** The row's offset in its block. */
    public static final String OFFSET = "__o";

    /** The part the row was read from, or the part a marker row stands for. */
    public static final String PART = "__part";

    /** 1 for a data row, 0 for a marker row. */
    public static final String IS_DATA = "__s";

    /** The alias of {@code system.parts} in the marker rows' query. */
    public static final String PARTS_ALIAS = "__parts";

    public static final String VIRTUAL_PART = "_part";
    public static final String VIRTUAL_PARTITION_ID = "_partition_id";
    public static final String VIRTUAL_BLOCK_NUMBER = "_block_number";
    public static final String VIRTUAL_BLOCK_OFFSET = "_block_offset";

    /** Every name above: a table column can't have one of them. */
    public static final Set<String> RESERVED =
            Set.of(
                    PARTITION,
                    BLOCK,
                    OFFSET,
                    PART,
                    IS_DATA,
                    PARTS_ALIAS,
                    VIRTUAL_PART,
                    VIRTUAL_PARTITION_ID,
                    VIRTUAL_BLOCK_NUMBER,
                    VIRTUAL_BLOCK_OFFSET);

    private ReaderColumns() {}
}
