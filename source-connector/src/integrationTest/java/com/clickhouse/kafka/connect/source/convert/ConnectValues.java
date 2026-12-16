package com.clickhouse.kafka.connect.source.convert;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;

/**
 * Whether a value came back from a converter exactly as it was sent.
 *
 * <p>With a schema: the same types, logical names, parameters and Java values, including their
 * classes ({@code Byte} isn't {@code Integer}). A required field may come back optional (Protobuf
 * reads every field so): the values are still the same. A name or parameter the converter adds
 * where the sent schema has none isn't a loss: Avro and Protobuf must name every record.
 *
 * <p>Without a schema (JSON without schemas): the value must be what the sent one looks like as
 * plain JSON, so a reader who knows the schema gets it back: integers as {@code Long}, floats as
 * {@code Double}, decimals as {@code BigDecimal}, dates as epoch days, timestamps as epoch
 * milliseconds, structs and string-keyed maps as {@code Map}, arrays as {@code List}.
 */
final class ConnectValues {

    private ConnectValues() {}

    /** Empty if {@code actual} is {@code expected}; else the first difference. */
    static Optional<String> difference(
            Schema expectedSchema, Object expected, Schema actualSchema, Object actual) {
        if (actualSchema == null) {
            Object plain = plain(expectedSchema, expected);
            return Objects.equals(plain, actual)
                    ? Optional.empty()
                    : Optional.of("expected " + describe(plain) + ", got " + describe(actual));
        }
        return difference("", expectedSchema, expected, actualSchema, actual);
    }

    private static Optional<String> difference(
            String path,
            Schema expectedSchema,
            Object expected,
            Schema actualSchema,
            Object actual) {
        Optional<String> schema = schemaDifference(path, expectedSchema, actualSchema);
        if (schema.isPresent()) {
            return schema;
        }
        if (expected == null || actual == null) {
            return expected == actual ? Optional.empty() : valueDifference(path, expected, actual);
        }
        switch (expectedSchema.type()) {
            case STRUCT:
                for (Field field : expectedSchema.fields()) {
                    Optional<String> d =
                            difference(
                                    path + "." + field.name(),
                                    field.schema(),
                                    ((Struct) expected).get(field),
                                    actualSchema.field(field.name()).schema(),
                                    ((Struct) actual).get(field.name()));
                    if (d.isPresent()) {
                        return d;
                    }
                }
                return Optional.empty();
            case ARRAY:
                List<?> expectedList = (List<?>) expected;
                List<?> actualList = (List<?>) actual;
                if (expectedList.size() != actualList.size()) {
                    return valueDifference(path, expected, actual);
                }
                for (int i = 0; i < expectedList.size(); i++) {
                    Optional<String> d =
                            difference(
                                    path + "[" + i + "]",
                                    expectedSchema.valueSchema(),
                                    expectedList.get(i),
                                    actualSchema.valueSchema(),
                                    actualList.get(i));
                    if (d.isPresent()) {
                        return d;
                    }
                }
                return Optional.empty();
            case MAP:
                Map<?, ?> expectedMap = (Map<?, ?>) expected;
                Map<?, ?> actualMap = (Map<?, ?>) actual;
                if (!sameClasses(expectedMap.keySet(), actualMap.keySet())
                        || !expectedMap.keySet().equals(actualMap.keySet())) {
                    return valueDifference(
                            path + " keys", expectedMap.keySet(), actualMap.keySet());
                }
                for (Map.Entry<?, ?> entry : expectedMap.entrySet()) {
                    Optional<String> d =
                            difference(
                                    path + "[" + entry.getKey() + "]",
                                    expectedSchema.valueSchema(),
                                    entry.getValue(),
                                    actualSchema.valueSchema(),
                                    actualMap.get(entry.getKey()));
                    if (d.isPresent()) {
                        return d;
                    }
                }
                return Optional.empty();
            default:
                return expected.getClass().equals(actual.getClass()) && expected.equals(actual)
                        ? Optional.empty()
                        : valueDifference(path, expected, actual);
        }
    }

    private static Optional<String> schemaDifference(String path, Schema expected, Schema actual) {
        if (expected.type() != actual.type()) {
            return Optional.of(
                    path + ": schema " + expected.type() + " came back " + actual.type());
        }
        if (expected.isOptional() && !actual.isOptional()) {
            return Optional.of(
                    path
                            + ": optional "
                            + expected.isOptional()
                            + " came back "
                            + actual.isOptional());
        }
        if (expected.name() != null && !expected.name().equals(actual.name())) {
            return Optional.of(path + ": name " + expected.name() + " came back " + actual.name());
        }
        Map<String, String> expectedParameters =
                expected.parameters() == null ? Map.of() : expected.parameters();
        Map<String, String> actualParameters =
                actual.parameters() == null ? Map.of() : actual.parameters();
        for (Map.Entry<String, String> p : expectedParameters.entrySet()) {
            if (!p.getValue().equals(actualParameters.get(p.getKey()))) {
                return Optional.of(
                        path
                                + ": parameter "
                                + p
                                + " came back "
                                + actualParameters.get(p.getKey()));
            }
        }
        if (expected.type() == Schema.Type.STRUCT) {
            List<String> expectedFields = names(expected);
            List<String> actualFields = names(actual);
            if (!expectedFields.equals(actualFields)) {
                return Optional.of(
                        path + ": fields " + expectedFields + " came back " + actualFields);
            }
        }
        return Optional.empty();
    }

    private static List<String> names(Schema struct) {
        List<String> names = new ArrayList<>();
        for (Field field : struct.fields()) {
            names.add(field.name());
        }
        return names;
    }

    private static boolean sameClasses(Iterable<?> expected, Iterable<?> actual) {
        for (Object e : expected) {
            for (Object a : actual) {
                if (!e.getClass().equals(a.getClass())) {
                    return false;
                }
            }
        }
        return true;
    }

    private static Optional<String> valueDifference(String path, Object expected, Object actual) {
        return Optional.of(path + ": expected " + describe(expected) + ", got " + describe(actual));
    }

    private static String describe(Object value) {
        return value == null ? "null" : value.getClass().getSimpleName() + " " + value;
    }

    // how a value looks as plain JSON, read back without a schema
    private static Object plain(Schema schema, Object value) {
        if (value == null) {
            return null;
        }
        if (Decimal.LOGICAL_NAME.equals(schema.name())) {
            return (BigDecimal) value;
        }
        if (Date.LOGICAL_NAME.equals(schema.name())) {
            return (long) Date.fromLogical(schema, (java.util.Date) value);
        }
        if (Timestamp.LOGICAL_NAME.equals(schema.name())) {
            return Timestamp.fromLogical(schema, (java.util.Date) value);
        }
        switch (schema.type()) {
            case INT8:
            case INT16:
            case INT32:
            case INT64:
                return ((Number) value).longValue();
            case FLOAT32:
                // JSON prints a float's shortest decimal form, which reads back as that double
                return Double.parseDouble(value.toString());
            case FLOAT64:
                return value;
            case STRUCT:
                Map<String, Object> fields = new LinkedHashMap<>();
                for (Field field : schema.fields()) {
                    fields.put(field.name(), plain(field.schema(), ((Struct) value).get(field)));
                }
                return fields;
            case ARRAY:
                List<Object> items = new ArrayList<>();
                for (Object item : (List<?>) value) {
                    items.add(plain(schema.valueSchema(), item));
                }
                return items;
            case MAP:
                Map<Object, Object> entries = new LinkedHashMap<>();
                ((Map<?, ?>) value)
                        .forEach(
                                (k, v) ->
                                        entries.put(
                                                plain(schema.keySchema(), k),
                                                plain(schema.valueSchema(), v)));
                return entries;
            default:
                return value;
        }
    }
}
