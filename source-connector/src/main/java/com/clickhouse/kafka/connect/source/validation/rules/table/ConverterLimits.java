package com.clickhouse.kafka.connect.source.validation.rules.table;

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Timestamp;

/**
 * What each value converter the sink connector supports can't write exactly, as found by sending
 * every type through it and reading it back (the converter round-trip tests). Each limit names its
 * fix. A converter the connector doesn't know isn't checked.
 */
final class ConverterLimits {

    static final String SCHEMAS_ENABLE = "schemas.enable";
    static final String OPTIONAL_FOR_NULLABLES = "optional.for.nullables";

    // Protobuf writes these as messages, which can be absent, so their null comes back
    private static final Set<String> SENT_AS_MESSAGES =
            Set.of(Decimal.LOGICAL_NAME, Date.LOGICAL_NAME, Timestamp.LOGICAL_NAME);

    private enum ValueConverter {
        JSON("org.apache.kafka.connect.json.JsonConverter"),
        JSON_SCHEMA("io.confluent.connect.json.JsonSchemaConverter"),
        AVRO("io.confluent.connect.avro.AvroConverter"),
        PROTOBUF("io.confluent.connect.protobuf.ProtobufConverter");

        private final String className;

        ValueConverter(String className) {
            this.className = className;
        }

        static Optional<ValueConverter> of(String className) {
            return Arrays.stream(values()).filter(c -> c.className.equals(className)).findFirst();
        }
    }

    // where a schema sits inside a column's
    private enum Slot {
        FIELD,
        ELEMENT,
        KEY,
        VALUE
    }

    private ConverterLimits() {}

    /** Why the value converter of {@code format} can't write a column of {@code schema} exactly. */
    static Optional<String> of(RecordFormat format, Schema schema) {
        Optional<ValueConverter> converter = format.valueConverter().flatMap(ValueConverter::of);
        if (converter.isEmpty()) {
            return Optional.empty();
        }
        switch (converter.get()) {
            case JSON:
                return json(schema, format.valueConverterFlag(SCHEMAS_ENABLE, true));
            case JSON_SCHEMA:
                return json(schema, true);
            case AVRO:
                return Optional.empty();
            case PROTOBUF:
                return protobuf(schema, format.valueConverterFlag(OPTIONAL_FOR_NULLABLES, false));
            default:
                throw new IllegalStateException("no limits for " + converter.get());
        }
    }

    private static Optional<String> json(Schema column, boolean withSchemas) {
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
                                "without schemas a decimal arrives as base64 text; set"
                                        + " value.converter.schemas.enable=true, or for UInt64"
                                        + " and 128/256-bit integers bigint.mode=string");
                    }
                    if (!withSchemas
                            && schema.type() == Schema.Type.MAP
                            && schema.keySchema().type() != Schema.Type.STRING) {
                        return Optional.of(
                                "without schemas a Map whose keys aren't text arrives as a list of"
                                        + " pairs; set map.mode=entries, or"
                                        + " value.converter.schemas.enable=true");
                    }
                    return Optional.empty();
                });
    }

    private static Optional<String> protobuf(Schema column, boolean optionalForNullables) {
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
                                "Protobuf writes a null as 0 or empty text; set"
                                        + " value.converter.optional.for.nullables=true");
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
