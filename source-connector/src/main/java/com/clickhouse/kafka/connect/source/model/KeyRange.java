package com.clickhouse.kafka.connect.source.model;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A range of the table's sort key: everything, {@code [lower, upper)} (lower optionally exclusive),
 * or a single key value. Key values are ClickHouse literals, kept as strings and never parsed, so a
 * stored plan reads back byte for byte.
 */
public final class KeyRange {

    private static final KeyRange ALL = new KeyRange(null, false, null, null);
    private static final Set<String> FIELDS = Set.of("lo", "lx", "hi", "eq");

    private final List<String> lower;
    private final boolean lowerExclusive;
    private final List<String> upper;
    private final List<String> equalTo;

    private KeyRange(
            List<String> lower, boolean lowerExclusive, List<String> upper, List<String> equalTo) {
        this.lower = lower;
        this.lowerExclusive = lowerExclusive;
        this.upper = upper;
        this.equalTo = equalTo;
    }

    public static KeyRange all() {
        return ALL;
    }

    /** An empty list means that end is open. */
    public static KeyRange between(List<String> lower, boolean lowerExclusive, List<String> upper) {
        return new KeyRange(
                lower.isEmpty() ? null : List.copyOf(lower),
                !lower.isEmpty() && lowerExclusive,
                upper.isEmpty() ? null : List.copyOf(upper),
                null);
    }

    public static KeyRange equalTo(List<String> key) {
        if (key.isEmpty()) {
            throw new IllegalArgumentException("an equality range needs a key");
        }
        return new KeyRange(null, false, null, List.copyOf(key));
    }

    public Optional<List<String>> lower() {
        return Optional.ofNullable(lower);
    }

    public boolean lowerExclusive() {
        return lowerExclusive;
    }

    public Optional<List<String>> upper() {
        return Optional.ofNullable(upper);
    }

    public Optional<List<String>> equalToKey() {
        return Optional.ofNullable(equalTo);
    }

    /** The plan's JSON form: {@code lo}, {@code lx}, {@code hi}, {@code eq}; open ends left out. */
    public Map<String, Object> toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        if (lower != null) {
            json.put("lo", lower);
        }
        if (lowerExclusive) {
            json.put("lx", true);
        }
        if (upper != null) {
            json.put("hi", upper);
        }
        if (equalTo != null) {
            json.put("eq", equalTo);
        }
        return json;
    }

    public static KeyRange fromJson(Map<String, ?> json) {
        for (String field : json.keySet()) {
            if (!FIELDS.contains(field)) {
                throw new IllegalArgumentException("unknown key-range field " + field);
            }
        }
        if (json.containsKey("eq")) {
            if (json.size() != 1) {
                throw new IllegalArgumentException("an equality range has no bounds: " + json);
            }
            return equalTo(strings(json.get("eq")));
        }
        Object lx = json.get("lx");
        if (lx != null && !(Boolean.TRUE.equals(lx) && json.containsKey("lo"))) {
            throw new IllegalArgumentException("lx must be true and come with lo: " + json);
        }
        boolean exclusive = lx != null;
        return between(
                json.containsKey("lo") ? strings(json.get("lo")) : List.of(),
                exclusive,
                json.containsKey("hi") ? strings(json.get("hi")) : List.of());
    }

    private static List<String> strings(Object value) {
        if (!(value instanceof List) || ((List<?>) value).isEmpty()) {
            throw new IllegalArgumentException("not a list of key values: " + value);
        }
        for (Object item : (List<?>) value) {
            if (!(item instanceof String)) {
                throw new IllegalArgumentException("key values are strings: " + value);
            }
        }
        @SuppressWarnings("unchecked") // checked element by element above
        List<String> strings = (List<String>) value;
        return strings;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof KeyRange)) {
            return false;
        }
        KeyRange other = (KeyRange) o;
        return lowerExclusive == other.lowerExclusive
                && Objects.equals(lower, other.lower)
                && Objects.equals(upper, other.upper)
                && Objects.equals(equalTo, other.equalTo);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lower, lowerExclusive, upper, equalTo);
    }

    @Override
    public String toString() {
        return toJson().toString();
    }
}
