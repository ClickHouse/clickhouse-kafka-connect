package com.clickhouse.kafka.connect.source.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * What a read returned with each row converted as it came in, and the required blocks it didn't
 * prove covered. Only a read whose stream ended cleanly has one.
 *
 * @param <T> what each row was converted to
 */
public final class ConvertedRead<T> {

    private final List<T> rows;
    private final IntervalSet missing;

    public ConvertedRead(List<T> rows, IntervalSet missing) {
        this.rows = List.copyOf(rows);
        this.missing = Objects.requireNonNull(missing);
    }

    /** A read's rows converted after the read, in order. */
    public static <T> ConvertedRead<T> of(ReadResult read, Function<ReadRow, T> convert) {
        List<T> rows = new ArrayList<>(read.rows().size());
        for (ReadRow row : read.rows()) {
            rows.add(convert.apply(row));
        }
        return new ConvertedRead<>(rows, read.missing());
    }

    public List<T> rows() {
        return rows;
    }

    /** Required blocks no counted part holds; the read is retried until this is empty. */
    public IntervalSet missing() {
        return missing;
    }

    public boolean isComplete() {
        return missing.isEmpty();
    }

    @Override
    public String toString() {
        return rows.size() + " rows" + (isComplete() ? "" : ", missing " + missing);
    }
}
