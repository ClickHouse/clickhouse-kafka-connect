package com.clickhouse.kafka.connect.source.connect.offsets;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The source partitions (offset keys) the connector writes. {@code t} is the table as {@code
 * database.table}, {@code p} the ClickHouse partition id; numbers are longs, as Connect's JSON
 * converter reads them back.
 */
public final class OffsetKeys {

    private OffsetKeys() {}

    /** The table as every key names it: {@code database.table}. */
    public static String table(String database, String table) {
        return database + "." + table;
    }

    /** The frozen plan of a sweep, stored once and named by its hash. */
    public static Map<String, Object> plan(
            String table, String partition, int sweep, int planIndex, String planHash) {
        return key(table, partition, "sw", (long) sweep, "pi", (long) planIndex, "ph", planHash);
    }

    /** Every plan of a sweep of several plans, by hash, committed with its first unit. */
    public static Map<String, Object> sweep(String table, String partition, int sweep) {
        return key(table, partition, "sw", (long) sweep);
    }

    /** A tile or ordered-stream unit of a plan. */
    public static Map<String, Object> unit(
            String table, String partition, int sweep, int planIndex, int unit) {
        return key(table, partition, "sw", (long) sweep, "pi", (long) planIndex, "u", (long) unit);
    }

    /** The delivered set of one slot of a partition. */
    public static Map<String, Object> slot(String table, String partition, int slot) {
        return key(table, partition, "slot", (long) slot);
    }

    /** One key slice of a block too large for one unit. */
    public static Map<String, Object> slice(
            String table, String partition, int slot, long block, int slice) {
        return key(table, partition, "slot", (long) slot, "blk", block, "sl", (long) slice);
    }

    /** The slice plan of such a block, named by its hash. */
    public static Map<String, Object> slicePlan(
            String table, String partition, int slot, long block, String slicePlanHash) {
        return key(table, partition, "slot", (long) slot, "blk", block, "sh", slicePlanHash);
    }

    /** The table's start set in {@code incremental} mode. */
    public static Map<String, Object> start(String table) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("t", table);
        key.put("start", 1L);
        return Collections.unmodifiableMap(key);
    }

    private static Map<String, Object> key(String table, String partition, Object... fields) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("t", table);
        key.put("p", partition);
        for (int i = 0; i < fields.length; i += 2) {
            key.put((String) fields[i], fields[i + 1]);
        }
        return Collections.unmodifiableMap(key);
    }
}
