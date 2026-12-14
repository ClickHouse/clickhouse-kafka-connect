package com.clickhouse.kafka.connect.source.offsets;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The value of an ordered-stream unit: how far it got, as {@code <block>} or {@code
 * <block>:<offset>}, and whether it's finished.
 */
public final class StreamProgress {

    private static final Set<String> FIELDS = Set.of("c", "ph");

    private final String planHash;
    private final String cursor;
    private final boolean done;

    private StreamProgress(String planHash, String cursor, boolean done) {
        this.planHash = planHash;
        this.cursor = cursor;
        this.done = done;
    }

    public static StreamProgress cursor(String planHash, String cursor) {
        return new StreamProgress(planHash, cursor, false);
    }

    public static StreamProgress done(String planHash, String cursor) {
        return new StreamProgress(planHash, cursor, true);
    }

    public static StreamProgress from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        String status = OffsetValues.status(key, value, OffsetValues.CURSOR, OffsetValues.DONE);
        return new StreamProgress(
                OffsetValues.string(key, value, "ph"),
                OffsetValues.string(key, value, "c"),
                status.equals(OffsetValues.DONE));
    }

    public String planHash() {
        return planHash;
    }

    public String cursor() {
        return cursor;
    }

    public boolean isDone() {
        return done;
    }

    public Map<String, Object> toOffset() {
        Map<String, Object> value =
                OffsetValues.value(done ? OffsetValues.DONE : OffsetValues.CURSOR);
        value.put("c", cursor);
        value.put("ph", planHash);
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof StreamProgress)) {
            return false;
        }
        StreamProgress other = (StreamProgress) o;
        return done == other.done && planHash.equals(other.planHash) && cursor.equals(other.cursor);
    }

    @Override
    public int hashCode() {
        return Objects.hash(planHash, cursor, done);
    }

    @Override
    public String toString() {
        return (done ? "done at " : "at ") + cursor;
    }
}
