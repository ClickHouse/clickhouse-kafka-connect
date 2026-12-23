package com.clickhouse.kafka.connect.source.clickhouse;

import static com.clickhouse.kafka.connect.source.model.ReaderColumns.BLOCK;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.IS_DATA;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.OFFSET;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.PART;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.PARTITION;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.PARTS_ALIAS;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.VIRTUAL_BLOCK_NUMBER;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.VIRTUAL_BLOCK_OFFSET;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.VIRTUAL_PART;
import static com.clickhouse.kafka.connect.source.model.ReaderColumns.VIRTUAL_PARTITION_ID;

/**
 * The SQL text of a unit read, in one place. A read selects the table's columns, then the reader
 * columns, from the data rows of a partition, {@code UNION ALL} one marker row per part the
 * answering server had at query start. {@link UnitQuery} only joins these pieces.
 */
final class ReadSql {

    // Server-side parameter names.
    static final String DATABASE = "db";
    static final String TABLE = "table";
    static final String PARTITION_ID = "p";
    static final String PART_NAME = "part";
    static final String PART_NAMES = "parts";

    static final String SELECT = "SELECT ";
    static final String SEPARATOR = ", ";
    static final String AND = " AND ";
    static final String UNION_ALL = " UNION ALL ";

    /** The reader columns of a data row; the table's columns come before them. */
    static final String DATA_READER_COLUMNS =
            "toString("
                    + VIRTUAL_PARTITION_ID
                    + ") AS "
                    + PARTITION
                    + ", toUInt64("
                    + VIRTUAL_BLOCK_NUMBER
                    + ") AS "
                    + BLOCK
                    + ", toUInt64("
                    + VIRTUAL_BLOCK_OFFSET
                    + ") AS "
                    + OFFSET
                    + ", toString("
                    + VIRTUAL_PART
                    + ") AS "
                    + PART
                    + ", toUInt8(1) AS "
                    + IS_DATA;

    static final String FROM_TABLE =
            " FROM {" + DATABASE + ":Identifier}.{" + TABLE + ":Identifier}";
    static final String IN_PARTITION =
            " WHERE " + VIRTUAL_PARTITION_ID + " = {" + PARTITION_ID + ":String}";
    static final String IN_PART = AND + VIRTUAL_PART + " = {" + PART_NAME + ":String}";
    // ClickHouse prunes the parts on it; a block filter alone prunes none (25.8)
    static final String IN_PARTS = AND + VIRTUAL_PART + " IN {" + PART_NAMES + ":Array(String)}";

    /**
     * The reader columns of a marker row: its partition and part; block, offset and the data flag
     * are 0. Qualified by the alias, so a table column called name, active, … can't shadow them.
     */
    static final String MARKER_READER_COLUMNS =
            PARTS_ALIAS
                    + ".partition_id, toUInt64(0), toUInt64(0), "
                    + PARTS_ALIAS
                    + ".name,"
                    + " toUInt8(0)";

    static final String FROM_PARTS =
            " FROM system.parts AS "
                    + PARTS_ALIAS
                    + " WHERE "
                    + PARTS_ALIAS
                    + ".database = {"
                    + DATABASE
                    + ":String}"
                    + AND
                    + PARTS_ALIAS
                    + ".table = {"
                    + TABLE
                    + ":String}"
                    + AND
                    + PARTS_ALIAS
                    + ".partition_id = {"
                    + PARTITION_ID
                    + ":String}";

    static final String MARKER_OF_PART = AND + PARTS_ALIAS + ".name = {" + PART_NAME + ":String}";
    static final String MARKERS_OF_PARTS =
            AND + PARTS_ALIAS + ".name IN {" + PART_NAMES + ":Array(String)}";

    // A part younger than this at query start may not be in the read's snapshot.
    private static final int SETTLE_SECONDS = 1;

    /**
     * Parts present when the query started: older than {@link #SETTLE_SECONDS}, and active or
     * removed since.
     */
    static final String PRESENT_AT_QUERY_START =
            AND
                    + PARTS_ALIAS
                    + ".modification_time < now() - "
                    + SETTLE_SECONDS
                    + " AND ("
                    + PARTS_ALIAS
                    + ".active OR "
                    + PARTS_ALIAS
                    + ".remove_time >= now() - "
                    + SETTLE_SECONDS
                    + ")";

    /**
     * A part read by name counts only if it is still active when {@code system.parts} is read. The
     * table's read snapshot is taken earlier, when the query is planned, so a part active then is
     * in it. One merged away since may be in the snapshot or not: its rows can't be told from "no
     * rows", so the read is incomplete. Tiles keep {@link #PRESENT_AT_QUERY_START}: they filter by
     * block, not by part name, so a part merged before the snapshot is read through the part that
     * took its blocks.
     */
    static final String ACTIVE_AFTER_THE_SNAPSHOT =
            AND
                    + PARTS_ALIAS
                    + ".modification_time < now() - "
                    + SETTLE_SECONDS
                    + AND
                    + PARTS_ALIAS
                    + ".active";

    /** No block is required: a closed set can't be empty, but the predicate must still parse. */
    static final String NO_BLOCKS = "0";

    private ReadSql() {}

    static String typeParameter(int column) {
        return "t" + column;
    }

    /** A marker row's value for a column: the default of the column's type. */
    static String defaultOfType(int column) {
        return "defaultValueOfTypeName({" + typeParameter(column) + ":String})";
    }

    static String block(long number) {
        return VIRTUAL_BLOCK_NUMBER + " = " + number;
    }

    static String blocks(long from, long to) {
        return VIRTUAL_BLOCK_NUMBER + " BETWEEN " + from + " AND " + to;
    }

    /** A Map read as its entries: client-v2 would collapse duplicate keys into one. */
    static String mapEntries(String map) {
        return "arrayZip(mapKeys(" + map + "), mapValues(" + map + "))";
    }

    /**
     * {@code read}, unless {@code column} holds text that isn't valid UTF-8 anywhere: then the
     * server throws {@code message}. The CAST drops LowCardinality, which throwIf misreads as true.
     */
    static String validUtf8(String column, String read, String message) {
        return "if(throwIf(CAST(NOT ifNull(isValidUTF8(toString("
                + column
                + ")), 1) AS UInt8), '"
                + message
                + "') = 0, "
                + read
                + ", "
                + read
                + ")";
    }

    static String as(String expression, String name) {
        return expression + " AS " + name;
    }
}
