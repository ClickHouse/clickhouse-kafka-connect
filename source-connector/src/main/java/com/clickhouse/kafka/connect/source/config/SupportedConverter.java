package com.clickhouse.kafka.connect.source.config;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * The Kafka Connect converters whose limits the connector knows, as found by sending every type
 * through each and reading it back. A converter is named as Connect names a plugin: by class name,
 * by simple name, or by simple name without {@code Converter}.
 */
public enum SupportedConverter {
    JSON("org.apache.kafka.connect.json.JsonConverter"),
    JSON_SCHEMA("io.confluent.connect.json.JsonSchemaConverter"),
    AVRO("io.confluent.connect.avro.AvroConverter"),
    PROTOBUF("io.confluent.connect.protobuf.ProtobufConverter");

    /** Kafka Connect's settings that choose a connector's own converters. */
    public static final String VALUE_CONVERTER = "value.converter";

    public static final String KEY_CONVERTER = "key.converter";

    private static final String SUFFIX = "Converter";

    private final String className;
    private final String simpleName;
    private final String alias;

    SupportedConverter(String className) {
        this.className = className;
        this.simpleName = className.substring(className.lastIndexOf('.') + 1);
        this.alias = simpleName.substring(0, simpleName.length() - SUFFIX.length());
    }

    /** The converter a {@code value.converter} or {@code key.converter} setting names. */
    public static Optional<SupportedConverter> of(String setting) {
        if (setting == null) {
            return Optional.empty();
        }
        String name = setting.trim();
        return Arrays.stream(values())
                .filter(
                        c ->
                                c.className.equals(name)
                                        || c.simpleName.equals(name)
                                        || c.alias.equals(name))
                .findFirst();
    }

    /** Every supported converter's class name, for a message. */
    public static String classNames() {
        return Arrays.stream(values()).map(c -> c.className).collect(Collectors.joining(", "));
    }

    public String className() {
        return className;
    }
}
