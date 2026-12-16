package com.clickhouse.kafka.connect.source.model;

import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What the planner needs to know about a sort-key column's type: whether tiles can be cut on its
 * values, and whether it has values no key range holds (NULL, NaN).
 */
public final class KeyColumnType {

    /** A number as ClickHouse prints it; anything else (nan, inf) is no cut value. */
    public static final Pattern PLAIN_NUMBER = Pattern.compile("-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?");

    private static final Pattern WRAPPED = Pattern.compile("(LowCardinality|Nullable)\\((.*)\\)");

    private static final Set<String> FLOATS = Set.of("Float32", "Float64", "BFloat16");

    private static final Set<String> NUMBERS =
            Set.of(
                    "UInt8",
                    "UInt16",
                    "UInt32",
                    "UInt64",
                    "UInt128",
                    "UInt256",
                    "Int8",
                    "Int16",
                    "Int32",
                    "Int64",
                    "Int128",
                    "Int256",
                    "Decimal",
                    "Decimal32",
                    "Decimal64",
                    "Decimal128",
                    "Decimal256",
                    "Float32",
                    "Float64",
                    "BFloat16");

    // compared with a quoted literal in the column's own order (verified on 25.8). Not
    // FixedString: its padding NUL bytes would sit raw in the literal.
    private static final Set<String> QUOTED =
            Set.of(
                    "String",
                    "Date",
                    "Date32",
                    "DateTime",
                    "DateTime64",
                    "UUID",
                    "Enum",
                    "Enum8",
                    "Enum16",
                    "IPv4",
                    "IPv6",
                    "Bool");

    private final String base;
    private final boolean nullable;

    private KeyColumnType(String base, boolean nullable) {
        this.base = base;
        this.nullable = nullable;
    }

    public static KeyColumnType of(String type) {
        String inner = type.trim();
        boolean nullable = false;
        Matcher m = WRAPPED.matcher(inner);
        while (m.matches()) {
            nullable |= m.group(1).equals("Nullable");
            inner = m.group(2).trim();
            m = WRAPPED.matcher(inner);
        }
        int bracket = inner.indexOf('(');
        return new KeyColumnType(bracket < 0 ? inner : inner.substring(0, bracket), nullable);
    }

    public boolean nullable() {
        return nullable;
    }

    public boolean floating() {
        return FLOATS.contains(base);
    }

    /** Values no key range holds: NULL, or NaN. */
    public boolean hasEdgeValues() {
        return nullable || floating();
    }

    /** Whether a tile can start at one of its values. */
    public boolean cuttable() {
        return NUMBERS.contains(base) || QUOTED.contains(base);
    }

    /** Its values are written bare; the others are quoted. */
    public boolean numeric() {
        return NUMBERS.contains(base);
    }

    /**
     * A DateTime: cut on its epoch seconds, never its printed wall time, which repeats in a
     * daylight-saving fold (verified on 25.8: a DateTime compares with an integer epoch).
     */
    public boolean epochSeconds() {
        return base.equals("DateTime");
    }

    /** A DateTime64: cut on its epoch, read as nanoseconds and written as decimal seconds. */
    public boolean epochNanos() {
        return base.equals("DateTime64");
    }
}
