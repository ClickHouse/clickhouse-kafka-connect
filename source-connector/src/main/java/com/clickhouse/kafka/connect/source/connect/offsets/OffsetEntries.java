package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.Map;
import java.util.Set;

/**
 * Checks an offset entry an operator wants to store, by the shape of its key, with the same decoder
 * the tasks read it with: what a task would refuse is refused before it's stored.
 */
public final class OffsetEntries {

    private static final String TABLE = "t";
    private static final String START = "start";
    private static final String SLOT = "slot";
    private static final String BLOCK = "blk";
    private static final String SLICE = "sl";
    private static final String SLICE_PLAN = "sh";
    private static final String SWEEP = "sw";
    private static final String PLAN_HASH = "ph";
    private static final String UNIT = "u";
    private static final String CURSOR = "cursor";
    private static final Set<String> SWEEP_KEY = Set.of(TABLE, "p", SWEEP);

    private OffsetEntries() {}

    /**
     * @param value the new value, or {@code null} for a reset, which is always allowed
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if a task would
     *     refuse the entry, or it belongs to another table
     */
    public static void check(String table, Map<String, ?> key, Map<String, ?> value) {
        if (!table.equals(key.get(TABLE))) {
            throw new IdentityConflictException("offset " + key + " isn't one of table " + table);
        }
        if (value == null) {
            return;
        }
        if (key.containsKey(START)) {
            OffsetCodec.decodeStart(key, value);
        } else if (key.containsKey(SLOT) && key.containsKey(SLICE)) {
            OffsetCodec.decodeSlice(key, value);
        } else if (key.containsKey(SLOT) && key.containsKey(BLOCK) && key.containsKey(SLICE_PLAN)) {
            OffsetCodec.decodeSlicePlan(key, value);
        } else if (key.containsKey(SLOT) && !key.containsKey(BLOCK)) {
            OffsetCodec.decodeSlot(key, value);
        } else if (key.containsKey(SWEEP) && key.containsKey(PLAN_HASH)) {
            OffsetCodec.decodePlan(key, value);
        } else if (key.containsKey(SWEEP) && key.containsKey(UNIT)) {
            if (CURSOR.equals(value.get("s"))) {
                OffsetCodec.decodeStream(key, value);
            } else {
                OffsetCodec.decodeUnit(key, value);
            }
        } else if (key.keySet().equals(SWEEP_KEY)) {
            OffsetCodec.decodeSweep(key, value);
        } else {
            throw new IdentityConflictException("offset " + key + " has no known shape");
        }
    }
}
