package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import java.util.Set;

/**
 * The SQL text of the metadata reads, in one place. Every query takes the database and table as
 * server-side parameters ({@code {db:String}}, {@code {table:String}}).
 */
final class MetadataSql {

    static final String TABLE =
            "SELECT engine, engine_full, sorting_key, toString(uuid) AS uuid FROM system.tables"
                    + " WHERE database = {db:String} AND name = {table:String}";

    static final String DATABASE_ENGINE =
            "SELECT engine FROM system.databases WHERE name = {db:String}";

    static final String SETTING_DEFAULTS =
            "SELECT name, value FROM system.merge_tree_settings"
                    + " WHERE name IN {names:Array(String)}";

    static final String COLUMNS =
            "SELECT name, type, default_kind, default_expression,"
                    + " toUInt8(is_in_sorting_key) AS in_sorting_key FROM system.columns"
                    + " WHERE database = {db:String} AND table = {table:String}"
                    + " ORDER BY position";

    /**
     * Legacy parts (level > 0, without both block columns) and the columns some part doesn't store,
     * in one query, so a merge can't change the parts between two reads. Each part's columns are
     * counted once (sumMap), so the cost is linear in parts × columns.
     */
    static final String PARTS_COLUMNS =
            "SELECT legacy, arrayFilter((c, n) -> n < parts, counts.1, counts.2) AS missing"
                    + " FROM (SELECT groupArrayIf(part_name, level > 0 AND block_columns < 2)"
                    + " AS legacy, sumMap(part_columns, arrayResize([toUInt64(1)],"
                    + " length(part_columns), toUInt64(1))) AS counts, count() AS parts"
                    + " FROM (SELECT name AS part_name, any(level) AS level,"
                    + " countIf(column IN ('_block_number', '_block_offset')) AS block_columns,"
                    + " groupArray(column) AS part_columns FROM system.parts_columns"
                    + " WHERE database = {db:String} AND table = {table:String} AND active"
                    + " GROUP BY name))";

    static final String ACTIVE_PARTS =
            "SELECT name, partition_id, min_block_number, max_block_number,"
                    + " toInt64(level) AS level, toInt64(rows) AS rows,"
                    + " hash_of_all_files FROM system.parts"
                    + " WHERE database = {db:String} AND table = {table:String}"
                    + " AND active ORDER BY partition_id, min_block_number";

    // the index's own columns; the rest are the sort-key expressions
    static final Set<String> INDEX_COLUMNS = Set.of("part_name", "mark_number", "rows_in_granule");

    static final String INDEX_COLUMNS_DESCRIBED =
            "DESCRIBE TABLE mergeTreeIndex({db:String}, {table:String})";

    // marks with rows hold their granule's first key; a part's final mark holds its last key
    static final String MARKS_SELECT = "SELECT part_name, toInt64(rows_in_granule) AS rows";
    static final String MARKS_FROM =
            " FROM mergeTreeIndex({db:String}, {table:String})"
                    + " WHERE rows_in_granule > 0 AND part_name IN {parts:Array(String)} ORDER BY ";
    static final String MARKS_ORDER_END = "part_name, mark_number";

    // NULL is flagged apart (an empty string is a key value too), and so is text that isn't valid
    // UTF-8 or holds a NUL byte: the client would decode it into other bytes than the key's.
    // Date-times are read as their epoch.
    static String markKey(int i, String quotedColumn, KeyColumnType type) {
        String value = quotedColumn;
        if (type.epochSeconds()) {
            value = "toUnixTimestamp(" + quotedColumn + ")";
        } else if (type.epochNanos()) {
            value = "toUnixTimestamp64Nano(" + quotedColumn + ")";
        }
        String text = "ifNull(toString(" + quotedColumn + "), '')";
        return ", ifNull(toString("
                + value
                + "), '') AS "
                + keyValue(i)
                + ", isNull("
                + quotedColumn
                + ") OR NOT isValidUTF8("
                + text
                + ") OR position("
                + text
                + ", char(0)) > 0 AS "
                + noValue(i);
    }

    static String keyValue(int i) {
        return "k" + i;
    }

    static String noValue(int i) {
        return "z" + i;
    }

    /** The replicas of a replicated table; no row for a table of one server. */
    static final String TABLE_REPLICAS =
            "SELECT toUInt64(total_replicas) AS replicas FROM system.replicas"
                    + " WHERE database = {db:String} AND table = {table:String}";

    /**
     * The smallest cluster with a shard that holds this server and as many hosts as the table has
     * replicas, so {@code clusterAllReplicas} reaches every replica's logs.
     */
    static final String CLUSTER_OF_REPLICAS =
            "SELECT cluster FROM system.clusters GROUP BY cluster, shard_num"
                    + " HAVING countIf(is_local) >= 1 AND count() >= {replicas:UInt64}"
                    + " ORDER BY count(), cluster LIMIT 1";

    // the logs of every replica of a cluster, or of this server
    static final String ON_CLUSTER = "clusterAllReplicas({cluster:String}, system.%s)";
    static final String ON_SERVER = "system.%s";
    static final String PART_LOG = "part_log";
    static final String QUERY_LOG = "query_log";

    /**
     * Part events of the table, {@code %s} its source: {@link #ON_CLUSTER} or {@link #ON_SERVER}.
     */
    static final String PART_EVENTS =
            "SELECT part_name, toString(event_type) AS event_type, toInt64(rows) AS rows,"
                    + " toInt64(dateDiff('second', event_time, now())) AS age FROM %s"
                    + " WHERE database = {db:String} AND table = {table:String}"
                    + " AND event_time >= now() - toIntervalSecond({lookback:UInt64})"
                    + " AND event_type IN ('NewPart', 'MergeParts', 'MutatePart', 'DownloadPart')";

    /**
     * Finished statements naming the table that mention a partition, a part or a truncation; the
     * checks decide what each did.
     */
    static final String TABLE_STATEMENTS =
            "SELECT query, current_database FROM %s"
                    + " WHERE event_time >= now() - toIntervalSecond({lookback:UInt64})"
                    + " AND type = 'QueryFinish' AND query_kind IN ('Alter', 'Drop')"
                    + " AND has(tables, {qualified:String})"
                    + " AND match(query, '(?i)\\\\b(PARTITION|PART|TRUNCATE)\\\\b')";

    static final String ROWS_IN_BLOCK =
            "SELECT count() AS n FROM {db:Identifier}.{table:Identifier}"
                    + " WHERE _partition_id = {partition:String} AND _block_number = {block:UInt64}";

    static final String UPTIME = "SELECT toInt64(uptime()) AS uptime";

    static final String SETTING_EXISTS = "SELECT 1 FROM system.settings WHERE name = {name:String}";

    private MetadataSql() {}
}
