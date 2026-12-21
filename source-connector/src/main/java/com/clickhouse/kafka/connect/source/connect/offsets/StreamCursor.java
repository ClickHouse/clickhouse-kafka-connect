package com.clickhouse.kafka.connect.source.connect.offsets;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * How far an ordered stream has got: the last delivered {@code <block>} or {@code
 * <block>:<offset>}, and whether the stream is finished.
 */
final class StreamCursor {

    private static final Pattern POSITION = Pattern.compile("(0|[1-9]\\d*)(:(0|[1-9]\\d*))?");

    private final String planHash;
    private final String position;
    private final boolean done;

    private StreamCursor(String planHash, String position, boolean done) {
        if (!POSITION.matcher(position).matches()) {
            throw new IllegalArgumentException("not a stream position: " + position);
        }
        this.planHash = Objects.requireNonNull(planHash);
        this.position = position;
        this.done = done;
    }

    public static StreamCursor at(String planHash, String position) {
        return new StreamCursor(planHash, position, false);
    }

    public static StreamCursor done(String planHash, String position) {
        return new StreamCursor(planHash, position, true);
    }

    public String planHash() {
        return planHash;
    }

    public String position() {
        return position;
    }

    public boolean isDone() {
        return done;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof StreamCursor)) {
            return false;
        }
        StreamCursor other = (StreamCursor) o;
        return done == other.done
                && planHash.equals(other.planHash)
                && position.equals(other.position);
    }

    @Override
    public int hashCode() {
        return Objects.hash(planHash, position, done);
    }

    @Override
    public String toString() {
        return (done ? "done at " : "at ") + position;
    }
}
