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

    // Appended to every read, so a user profile can't shorten a result: LIMIT or an overflow mode
    // of "break" would silently drop rows (parts, columns, unit rows), so limits must throw.
    // Written into the SQL, so every query path carries them. All exist on 25.8, the minimum.
    static final String COMPLETE_RESULTS =
            " SETTINGS limit = 0, offset = 0, result_overflow_mode = 'throw',"
                    + " read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw',"
                    + " timeout_overflow_mode = 'throw', timeout_overflow_mode_leaf = 'throw',"
                    + " additional_table_filters = {}, additional_result_filter = '',"
                    + " enable_parallel_replicas = 0, max_parallel_replicas = 1";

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

    /** No block is required: a closed set can't be empty, but the predicate must still parse. */
    static final String NO_BLOCKS = "0";

    private ReadSql() {}

    /**
     * Parts present when the query started: older than {@code settleSeconds}, and active or removed
     * since. A younger part may not be in the read's snapshot.
     */
    static String presentAtQueryStart(int settleSeconds) {
        return AND
                + PARTS_ALIAS
                + ".modification_time < now() - "
                + settleSeconds
                + " AND ("
                + PARTS_ALIAS
                + ".active OR "
                + PARTS_ALIAS
                + ".remove_time >= now() - "
                + settleSeconds
                + ")";
    }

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
