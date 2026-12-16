package com.clickhouse.kafka.connect.source.model;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An immutable set of non-negative longs (block numbers or slot positions), kept as sorted,
 * disjoint, non-adjacent ranges. Its string form is canonical: equal sets have equal strings, e.g.
 * {@code "1-65,67-131,197"}; the empty set is {@code ""}.
 */
public final class IntervalSet {

    private static final IntervalSet EMPTY = new IntervalSet(new long[0]);
    private static final Pattern RANGE = Pattern.compile("(0|[1-9]\\d*)(?:-(0|[1-9]\\d*))?");

    // from0, to0, from1, to1, ... (inclusive)
    private final long[] bounds;

    private IntervalSet(long[] bounds) {
        this.bounds = bounds;
    }

    public static IntervalSet empty() {
        return EMPTY;
    }

    public static IntervalSet range(long from, long to) {
        if (from < 0 || to < from) {
            throw new IllegalArgumentException("invalid range " + from + "-" + to);
        }
        return new IntervalSet(new long[] {from, to});
    }

    public static IntervalSet of(long... values) {
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        Builder builder = new Builder(sorted.length);
        for (long v : sorted) {
            if (v < 0) {
                throw new IllegalArgumentException("negative value " + v);
            }
            builder.append(v, v);
        }
        return builder.build();
    }

    /** Parses the canonical form; anything else (unsorted, overlapping, spaces) is refused. */
    public static IntervalSet parse(String text) {
        if (text.isEmpty()) {
            return EMPTY;
        }
        String[] parts = text.split(",", -1);
        long[] bounds = new long[parts.length * 2];
        for (int i = 0; i < parts.length; i++) {
            Matcher m = RANGE.matcher(parts[i]);
            if (!m.matches()) {
                throw new IllegalArgumentException("not an interval set: \"" + text + "\"");
            }
            long from = parseLong(m.group(1), text);
            long to = m.group(2) == null ? from : parseLong(m.group(2), text);
            boolean afterPrevious = i == 0 || from - 1 > bounds[2 * i - 1];
            boolean singleWrittenAsRange = m.group(2) != null && to == from;
            if (to < from || !afterPrevious || singleWrittenAsRange) {
                throw new IllegalArgumentException("not canonical: \"" + text + "\"");
            }
            bounds[2 * i] = from;
            bounds[2 * i + 1] = to;
        }
        return new IntervalSet(bounds);
    }

    /** How many values it holds. */
    public long size() {
        long size = 0;
        for (long[] range : ranges()) {
            size += range[1] - range[0] + 1;
        }
        return size;
    }

    public boolean isEmpty() {
        return bounds.length == 0;
    }

    /** Binary search over the ranges: O(log r). */
    public boolean contains(long value) {
        int lo = 0;
        int hi = bounds.length / 2 - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (value < bounds[2 * mid]) {
                hi = mid - 1;
            } else if (value > bounds[2 * mid + 1]) {
                lo = mid + 1;
            } else {
                return true;
            }
        }
        return false;
    }

    /** The number of values in the set. */
    public long count() {
        long count = 0;
        for (int i = 0; i < bounds.length; i += 2) {
            count += bounds[i + 1] - bounds[i] + 1;
        }
        return count;
    }

    public int rangeCount() {
        return bounds.length / 2;
    }

    public OptionalLong min() {
        return isEmpty() ? OptionalLong.empty() : OptionalLong.of(bounds[0]);
    }

    public OptionalLong max() {
        return isEmpty() ? OptionalLong.empty() : OptionalLong.of(bounds[bounds.length - 1]);
    }

    /** The ranges as {@code [from, to]} pairs; each array is a copy. */
    public List<long[]> ranges() {
        List<long[]> ranges = new ArrayList<>(rangeCount());
        for (int i = 0; i < bounds.length; i += 2) {
            ranges.add(new long[] {bounds[i], bounds[i + 1]});
        }
        return ranges;
    }

    public IntervalSet with(long value) {
        return contains(value) ? this : union(of(value));
    }

    public IntervalSet union(IntervalSet other) {
        Builder builder = new Builder(bounds.length + other.bounds.length);
        int i = 0;
        int j = 0;
        while (i < bounds.length || j < other.bounds.length) {
            boolean takeThis =
                    j >= other.bounds.length || (i < bounds.length && bounds[i] <= other.bounds[j]);
            if (takeThis) {
                builder.append(bounds[i], bounds[i + 1]);
                i += 2;
            } else {
                builder.append(other.bounds[j], other.bounds[j + 1]);
                j += 2;
            }
        }
        return builder.build();
    }

    public IntervalSet intersect(IntervalSet other) {
        Builder builder = new Builder(Math.min(bounds.length, other.bounds.length) * 2);
        int i = 0;
        int j = 0;
        while (i < bounds.length && j < other.bounds.length) {
            long from = Math.max(bounds[i], other.bounds[j]);
            long to = Math.min(bounds[i + 1], other.bounds[j + 1]);
            if (from <= to) {
                builder.append(from, to);
            }
            if (bounds[i + 1] < other.bounds[j + 1]) {
                i += 2;
            } else {
                j += 2;
            }
        }
        return builder.build();
    }

    /**
     * The values between {@code from} and {@code to}, inclusive: found by binary search, so it
     * costs the ranges it returns, not the ranges before them.
     */
    public IntervalSet within(long from, long to) {
        int lo = 0;
        int hi = bounds.length / 2;
        // the first range that ends at or after from
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (bounds[2 * mid + 1] < from) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Builder builder = new Builder(2);
        for (int i = 2 * lo; i < bounds.length && bounds[i] <= to; i += 2) {
            builder.append(Math.max(bounds[i], from), Math.min(bounds[i + 1], to));
        }
        return builder.build();
    }

    public IntervalSet minus(IntervalSet other) {
        Builder builder = new Builder(bounds.length + other.bounds.length);
        int j = 0;
        for (int i = 0; i < bounds.length; i += 2) {
            long from = bounds[i];
            long to = bounds[i + 1];
            while (j < other.bounds.length && other.bounds[j + 1] < from) {
                j += 2;
            }
            long next = from;
            boolean covered = false;
            for (int k = j; k < other.bounds.length && other.bounds[k] <= to; k += 2) {
                if (other.bounds[k] > next) {
                    builder.append(next, other.bounds[k] - 1);
                }
                if (other.bounds[k + 1] >= to) {
                    covered = true;
                    break;
                }
                next = Math.max(next, other.bounds[k + 1] + 1);
            }
            if (!covered) {
                builder.append(next, to);
            }
        }
        return builder.build();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof IntervalSet && Arrays.equals(bounds, ((IntervalSet) o).bounds);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bounds);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < bounds.length; i += 2) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(bounds[i]);
            if (bounds[i + 1] != bounds[i]) {
                sb.append('-').append(bounds[i + 1]);
            }
        }
        return sb.toString();
    }

    private static long parseLong(String digits, String text) {
        try {
            return Long.parseLong(digits);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("value out of range in \"" + text + "\"", e);
        }
    }

    /** Builds a set from ranges given in ascending order of their start, in linear time. */
    public static Builder builder() {
        return new Builder(2);
    }

    /** Collects ranges in ascending order of their start, joining overlapping or adjacent ones. */
    public static final class Builder {
        private long[] bounds;
        private int size;

        private Builder(int capacity) {
            bounds = new long[Math.max(capacity, 2)];
        }

        /**
         * @throws IllegalArgumentException if the range is invalid or starts before the last one
         */
        public Builder add(long from, long to) {
            if (from < 0 || to < from || (size > 0 && from < bounds[size - 2])) {
                throw new IllegalArgumentException("range " + from + "-" + to + " out of order");
            }
            append(from, to);
            return this;
        }

        private void append(long from, long to) {
            // from - 1 can't underflow: values are never negative
            if (size > 0 && from - 1 <= bounds[size - 1]) {
                bounds[size - 1] = Math.max(bounds[size - 1], to);
                return;
            }
            if (size + 2 > bounds.length) {
                bounds = Arrays.copyOf(bounds, Math.max(4, bounds.length * 2));
            }
            bounds[size++] = from;
            bounds[size++] = to;
        }

        public IntervalSet build() {
            return size == 0 ? EMPTY : new IntervalSet(Arrays.copyOf(bounds, size));
        }
    }
}
