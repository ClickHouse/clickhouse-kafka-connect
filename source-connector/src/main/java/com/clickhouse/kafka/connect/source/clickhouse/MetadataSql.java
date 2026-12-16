package com.clickhouse.kafka.connect.source.clickhouse;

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

    static final String SETTING_EXISTS = "SELECT 1 FROM system.settings WHERE name = {name:String}";

    private MetadataSql() {}
}
