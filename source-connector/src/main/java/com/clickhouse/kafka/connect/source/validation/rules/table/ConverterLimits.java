package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SupportedConverter;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.regex.Pattern;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Timestamp;

/**
 * What each value converter the sink connector supports can't write exactly, as found by sending
 * every type through it and reading it back (the converter round-trip tests). Each limit names its
 * fix.
 */
final class ConverterLimits {

    static final String SCHEMAS_ENABLE = "schemas.enable";
    static final String OPTIONAL_FOR_NULLABLES = "optional.for.nullables";

    // Protobuf writes these as messages, which can be absent, so their null comes back
    private static final Set<String> SENT_AS_MESSAGES =
            Set.of(Decimal.LOGICAL_NAME, Date.LOGICAL_NAME, Timestamp.LOGICAL_NAME);

    // where a schema sits inside a column's
    private enum Slot {
        FIELD,
        ELEMENT,
        KEY,
        VALUE
    }

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final String NOT_AN_IDENTIFIER =
            "Avro and Protobuf take only names of letters, digits and _ that don't start with a"
                    + " digit";

    private ConverterLimits() {}

    /** Why {@code converter} can't write the column {@code name} of {@code schema} exactly. */
    static Optional<String> of(RecordConverter converter, String name, Schema schema) {
        SupportedConverter supported = converter.converter();
        switch (supported) {
            case JSON:
                return json(schema, converter, converter.flag(SCHEMAS_ENABLE, true));
            case JSON_SCHEMA:
                return json(schema, converter, true);
            case AVRO:
                return identifiers(name, schema);
            case PROTOBUF:
                return identifiers(name, schema)
                        .or(
                                () ->
                                        protobuf(
                                                schema,
                                                converter,
                                                converter.flag(OPTIONAL_FOR_NULLABLES, false)));
            default:
                throw new IllegalStateException("no limits for " + supported);
        }
    }

    // Avro and Protobuf refuse other names when they write the schema, at the first record; Avro's
    // scrub.invalid.names renames them instead
    private static Optional<String> identifiers(String name, Schema column) {
        if (!IDENTIFIER.matcher(name).matches()) {
            return Optional.of(
                    NOT_AN_IDENTIFIER + "; rename the column, or use the JSON converter");
        }
        return first(
                column,
                Slot.FIELD,
                (schema, slot) ->
                        schema.type() == Schema.Type.STRUCT
                                ? schema.fields().stream()
                                        .map(Field::name)
                                        .filter(n -> !IDENTIFIER.matcher(n).matches())
                                        .findFirst()
                                        .map(
                                                n ->
                                                        "its element "
                                                                + n
                                                                + ": "
                                                                + NOT_AN_IDENTIFIER
                                                                + "; rename the Tuple element, or"
                                                                + " use the JSON converter")
                                : Optional.empty());
    }

    private static Optional<String> json(
            Schema column, RecordConverter converter, boolean withSchemas) {
        return first(
                column,
                Slot.FIELD,
                (schema, slot) -> {
                    if (schema.type() == Schema.Type.FLOAT32
                            || schema.type() == Schema.Type.FLOAT64) {
                        return Optional.of(
                                "the JSON converters write NaN, the infinities and -0.0 as 0;"
                                        + " use the Avro or Protobuf converter");
                    }
                    if (!withSchemas && Decimal.LOGICAL_NAME.equals(schema.name())) {
                        return Optional.of(
                                "without schemas a decimal arrives as base64 text; set "
                                        + converter.setting(SCHEMAS_ENABLE)
                                        + "=true, or for UInt64"
                                        + " and 128/256-bit integers bigint.mode=string");
                    }
                    if (!withSchemas
                            && schema.type() == Schema.Type.MAP
                            && schema.keySchema().type() != Schema.Type.STRING) {
                        return Optional.of(
                                "without schemas a Map whose keys aren't text arrives as a list of"
                                        + " pairs; set map.mode=entries, or "
                                        + converter.setting(SCHEMAS_ENABLE)
                                        + "=true");
                    }
                    return Optional.empty();
                });
    }

    private static Optional<String> protobuf(
            Schema column, RecordConverter converter, boolean optionalForNullables) {
        return first(
                column,
                Slot.FIELD,
                (schema, slot) -> {
                    if (schema.type() == Schema.Type.ARRAY) {
                        Schema element = schema.valueSchema();
                        if (element.type() == Schema.Type.ARRAY) {
                            return Optional.of(
                                    "Protobuf can't nest arrays; use the Avro converter");
                        }
                        if (element.isOptional()) {
                            return Optional.of(
                                    "Protobuf can't write a null array element; use the Avro"
                                            + " converter");
                        }
                    }
                    if (schema.type() == Schema.Type.MAP
                            && (schema.valueSchema().type() == Schema.Type.ARRAY
                                    || schema.valueSchema().isOptional())) {
                        return Optional.of(
                                "Protobuf can't write a Map whose values are arrays or Nullable;"
                                        + " set map.mode=entries");
                    }
                    if (slot == Slot.FIELD
                            && schema.isOptional()
                            && !optionalForNullables
                            && schema.type() != Schema.Type.STRUCT
                            && (schema.name() == null
                                    || !SENT_AS_MESSAGES.contains(schema.name()))) {
                        return Optional.of(
                                "Protobuf writes a null as 0 or empty text; set "
                                        + converter.setting(OPTIONAL_FOR_NULLABLES)
                                        + "=true");
                    }
                    return Optional.empty();
                });
    }

    // the first limit of the schema or of a schema inside it, depth first
    private static Optional<String> first(
            Schema schema, Slot slot, BiFunction<Schema, Slot, Optional<String>> limit) {
        Optional<String> found = limit.apply(schema, slot);
        if (found.isPresent()) {
            return found;
        }
        switch (schema.type()) {
            case STRUCT:
                for (Field field : schema.fields()) {
                    found = first(field.schema(), Slot.FIELD, limit);
                    if (found.isPresent()) {
                        return found;
                    }
                }
                return Optional.empty();
            case ARRAY:
                return first(schema.valueSchema(), Slot.ELEMENT, limit);
            case MAP:
                found = first(schema.keySchema(), Slot.KEY, limit);
                return found.isPresent() ? found : first(schema.valueSchema(), Slot.VALUE, limit);
            default:
                return Optional.empty();
        }
    }
}
