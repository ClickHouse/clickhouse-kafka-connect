package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.guard.StopException;
import com.clickhouse.kafka.connect.source.guard.StopReason;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Rules shared by every offset value: a format version, a status, no unknown fields and a size cap.
 * A value that breaks them stops the task; it's never read as a fresh start.
 */
final class OffsetValues {

    static final long VERSION = 1L;
    static final int MAX_VALUE_BYTES = 256 * 1024;

    static final String DONE = "done";
    static final String PARTIAL = "partial";
    static final String CURSOR = "cursor";

    private OffsetValues() {}

    /** The value of every record of a unit except the first and the last. */
    static Map<String, Object> partial() {
        return value(PARTIAL);
    }

    static Map<String, Object> value(String status) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("v", VERSION);
        value.put("s", status);
        return value;
    }

    /**
     * Checks the common rules and that every field is {@code v}, {@code s} or one of {@code
     * fields}.
     */
    static Map<String, ?> checked(Map<String, ?> key, Map<String, ?> value, Set<String> fields) {
        if (PARTIAL.equals(value.get("s"))) {
            throw new StopException(
                    StopReason.PARTIAL_OFFSET, "committed partial offset for " + key);
        }
        Object version = value.get("v");
        boolean integer = version instanceof Long || version instanceof Integer;
        if (!integer || ((Number) version).longValue() != VERSION) {
            throw new StopException(
                    StopReason.IDENTITY, "unknown offset format " + version + " for " + key);
        }
        for (String field : value.keySet()) {
            if (!field.equals("v") && !field.equals("s") && !fields.contains(field)) {
                throw new StopException(
                        StopReason.IDENTITY, "unknown offset field " + field + " for " + key);
            }
        }
        if (serializedBytes(value) > MAX_VALUE_BYTES) {
            throw new StopException(
                    StopReason.IDENTITY,
                    "offset value over " + MAX_VALUE_BYTES + " bytes for " + key);
        }
        return value;
    }

    /** The value's size once Connect writes it: UTF-8 JSON, with strings escaped. */
    static long serializedBytes(Map<String, ?> value) {
        return PlanJson.utf8Length(value);
    }

    static String status(Map<String, ?> key, Map<String, ?> value, String... allowed) {
        String status = string(key, value, "s");
        for (String s : allowed) {
            if (s.equals(status)) {
                return status;
            }
        }
        throw new StopException(StopReason.IDENTITY, "unexpected status " + status + " for " + key);
    }

    static String string(Map<String, ?> key, Map<String, ?> value, String field) {
        Object v = value.get(field);
        if (!(v instanceof String)) {
            throw new StopException(StopReason.IDENTITY, field + " isn't a string for " + key);
        }
        return (String) v;
    }

    /** Connect reads offsets back as Long; values built in memory may hold Integer. */
    static long number(Map<String, ?> key, Map<String, ?> value, String field) {
        Object v = value.get(field);
        if (!(v instanceof Long) && !(v instanceof Integer)) {
            throw new StopException(StopReason.IDENTITY, field + " isn't an integer for " + key);
        }
        return ((Number) v).longValue();
    }

    static StopException unreadable(Map<String, ?> key, String what, RuntimeException cause) {
        return new StopException(StopReason.IDENTITY, what + " unreadable for " + key, cause);
    }
}
