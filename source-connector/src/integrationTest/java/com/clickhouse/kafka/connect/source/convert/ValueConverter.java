package com.clickhouse.kafka.connect.source.convert;

import io.confluent.connect.avro.AvroConverter;
import io.confluent.connect.json.JsonSchemaConverter;
import io.confluent.connect.protobuf.ProtobufConverter;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.Converter;

/** The value converters the sink connector supports, as a user would configure them. */
enum ValueConverter {
    JSON_WITH_SCHEMAS(JsonConverter.class, JsonConverter::new, false, "schemas.enable", "true"),
    JSON_WITHOUT_SCHEMAS(JsonConverter.class, JsonConverter::new, false, "schemas.enable", "false"),
    JSON_SCHEMA(JsonSchemaConverter.class, JsonSchemaConverter::new, true),
    AVRO(AvroConverter.class, AvroConverter::new, true),
    PROTOBUF(ProtobufConverter.class, ProtobufConverter::new, true),
    PROTOBUF_OPTIONAL_NULLABLES(
            ProtobufConverter.class,
            ProtobufConverter::new,
            true,
            "optional.for.nullables",
            "true");

    private static final String REGISTRY_URL = "schema.registry.url";

    private final Class<? extends Converter> type;
    private final Supplier<Converter> factory;
    private final boolean usesRegistry;
    private final Map<String, String> settings = new HashMap<>();

    ValueConverter(
            Class<? extends Converter> type,
            Supplier<Converter> factory,
            boolean usesRegistry,
            String... settings) {
        this.type = type;
        this.factory = factory;
        this.usesRegistry = usesRegistry;
        for (int i = 0; i < settings.length; i += 2) {
            this.settings.put(settings[i], settings[i + 1]);
        }
    }

    /** The connector settings that pick this converter: {@code value.converter} and its own. */
    Map<String, String> connectorProps() {
        return connectorProps(SchemaRegistry.url());
    }

    /** The same, with the Schema Registry at {@code registryUrl} (unused without one). */
    Map<String, String> connectorProps(String registryUrl) {
        Map<String, String> props = new HashMap<>();
        props.put("value.converter", type.getName());
        settings.forEach((k, v) -> props.put("value.converter." + k, v));
        if (usesRegistry) {
            props.put("value.converter." + REGISTRY_URL, registryUrl);
        }
        return props;
    }

    /** A value converter configured as Connect configures it from {@link #connectorProps()}. */
    Converter create() {
        return create(SchemaRegistry.url());
    }

    /** The same, with the Schema Registry at {@code registryUrl} (unused without one). */
    Converter create(String registryUrl) {
        Map<String, String> config = new HashMap<>(settings);
        if (usesRegistry) {
            config.put(REGISTRY_URL, registryUrl);
        }
        Converter converter = factory.get();
        converter.configure(config, false);
        return converter;
    }
}
