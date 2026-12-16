package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * How a column reaches Kafka: the converters give it its Connect schema, then Kafka Connect's value
 * converter writes the bytes. Only a {@code value.converter} set on the connector is known; the
 * worker's own default isn't visible to a connector.
 */
public final class RecordFormat {

    static final String VALUE_CONVERTER = "value.converter";

    private static final String SETTING_PREFIX = VALUE_CONVERTER + ".";

    private final ConverterChain converters;
    private final String valueConverter;
    private final Map<String, String> valueConverterSettings;

    private RecordFormat(
            ConverterChain converters,
            String valueConverter,
            Map<String, String> valueConverterSettings) {
        this.converters = Objects.requireNonNull(converters);
        this.valueConverter = valueConverter;
        this.valueConverterSettings = valueConverterSettings;
    }

    /** The converters the connector uses, and the value converter its settings choose. */
    public static RecordFormat of(ConverterChain converters, SourceConfig config) {
        Map<String, Object> props = config.originals();
        Object valueConverter = props.get(VALUE_CONVERTER);
        Map<String, String> settings = new HashMap<>();
        // Connect passes null values through, so this isn't Map.copyOf
        config.originalsWithPrefix(SETTING_PREFIX)
                .forEach((k, v) -> settings.put(k, v == null ? null : v.toString().trim()));
        return new RecordFormat(
                converters,
                valueConverter == null ? null : valueConverter.toString().trim(),
                Collections.unmodifiableMap(settings));
    }

    ConverterChain converters() {
        return converters;
    }

    /** The class name of the connector's own value converter, if it sets one. */
    Optional<String> valueConverter() {
        return Optional.ofNullable(valueConverter);
    }

    /** A boolean setting of the value converter, as Kafka's {@code ConfigDef} reads one. */
    boolean valueConverterFlag(String setting, boolean defaultValue) {
        String value = valueConverterSettings.get(setting);
        return value == null || value.isEmpty() ? defaultValue : Boolean.parseBoolean(value);
    }
}
