package com.clickhouse.kafka.connect.source.convert;

import com.clickhouse.kafka.connect.source.Golden;
import com.clickhouse.kafka.connect.source.config.BigIntMode;
import com.clickhouse.kafka.connect.source.config.MapMode;
import com.clickhouse.kafka.connect.source.config.TypeLabels;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.Test;

/** Every type's schema in each mode, or its refusal, exactly: one switch must give both. */
class ConvertersGoldenTest {

    private static final List<String> TYPES =
            List.of(
                    "Bool",
                    "Int8",
                    "UInt8",
                    "Int16",
                    "UInt16",
                    "Int32",
                    "UInt32",
                    "Int64",
                    "UInt64",
                    "Int128",
                    "UInt128",
                    "Int256",
                    "UInt256",
                    "Decimal(9, 2)",
                    "Decimal32(3)",
                    "Decimal64(4)",
                    "Decimal128(5)",
                    "Decimal256(6)",
                    "BFloat16",
                    "Float32",
                    "Float64",
                    "String",
                    "FixedString(4)",
                    "UUID",
                    "IPv4",
                    "IPv6",
                    "Date",
                    "Date32",
                    "DateTime",
                    "DateTime('UTC')",
                    "DateTime32",
                    "DateTime64(3)",
                    "DateTime64(6, 'UTC')",
                    "DateTime64(9)",
                    "Enum8('a' = 1, 'b' = 2)",
                    "Enum16('x' = 1)",
                    "Point",
                    "Ring",
                    "LineString",
                    "MultiPoint",
                    "Polygon",
                    "MultiLineString",
                    "MultiPolygon",
                    "Nullable(Int32)",
                    "Nullable(String)",
                    "LowCardinality(String)",
                    "LowCardinality(Nullable(String))",
                    "Array(Int32)",
                    "Array(Nullable(String))",
                    "Array(Array(UInt8))",
                    "Array(Point)",
                    "Array(IPv6)",
                    "Array(Map(String, Int32))",
                    "Tuple(Int32, String)",
                    "Tuple(a Int32, b String)",
                    "Tuple(a Int32, b Map(String, Int32))",
                    "Nested(a Int32, b String)",
                    "Map(String, Int32)",
                    "Map(String, Array(Int32))",
                    "Map(String, Map(String, Int32))",
                    "Map(LowCardinality(String), UInt64)",
                    "SimpleAggregateFunction(sum, UInt64)",
                    "SimpleAggregateFunction(anyLast, Nullable(String))",
                    "AggregateFunction(sum, UInt64)",
                    "JSON",
                    "Object('json')",
                    "Variant(Int32, String)",
                    "Dynamic",
                    "Time",
                    "Time64(3)",
                    "Interval Second",
                    "Nothing",
                    "Array(JSON)",
                    "Tuple(Int32, Dynamic)",
                    "NoSuchType");

    private static final Map<String, BuiltInConverters> MODES = modes();

    private static Map<String, BuiltInConverters> modes() {
        Map<String, BuiltInConverters> modes = new TreeMap<>();
        modes.put(
                "clickhouse/decimal/strict",
                new BuiltInConverters(TypeLabels.CLICKHOUSE, BigIntMode.DECIMAL, MapMode.STRICT));
        modes.put(
                "debezium/string/entries",
                new BuiltInConverters(TypeLabels.DEBEZIUM, BigIntMode.STRING, MapMode.ENTRIES));
        return modes;
    }

    private static String describe(Schema schema) {
        StringBuilder out = new StringBuilder(schema.type().toString());
        if (schema.name() != null) {
            out.append(' ').append(schema.name());
        }
        if (schema.parameters() != null && !schema.parameters().isEmpty()) {
            out.append(' ').append(new TreeMap<>(schema.parameters()));
        }
        if (schema.isOptional()) {
            out.append('?');
        }
        switch (schema.type()) {
            case ARRAY:
                out.append('<').append(describe(schema.valueSchema())).append('>');
                break;
            case MAP:
                out.append('<')
                        .append(describe(schema.keySchema()))
                        .append(", ")
                        .append(describe(schema.valueSchema()))
                        .append('>');
                break;
            case STRUCT:
                out.append('{');
                for (Field field : schema.fields()) {
                    out.append(field.name())
                            .append(": ")
                            .append(describe(field.schema()))
                            .append("; ");
                }
                out.append('}');
                break;
            default:
                break;
        }
        return out.toString();
    }

    @Test
    void everyTypeIsSentOrRefusedAsBefore() {
        StringBuilder out = new StringBuilder();
        for (String type : TYPES) {
            out.append("-- ").append(type).append('\n');
            String refusal = BuiltInConverters.refusalOf(type).orElse(null);
            if (refusal != null) {
                out.append("refused: ").append(refusal).append('\n');
                continue;
            }
            MODES.forEach(
                    (mode, mapping) -> {
                        String result;
                        try {
                            result = describe(mapping.forColumn("c", type).schema());
                        } catch (RuntimeException e) {
                            result = e.getClass().getSimpleName() + ": " + e.getMessage();
                        }
                        out.append(mode).append(": ").append(result).append('\n');
                    });
        }
        Golden.assertMatches("converters.txt", out.toString());
    }
}
