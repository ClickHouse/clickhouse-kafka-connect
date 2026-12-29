package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SupportedConverter;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * A converter the connector sets, {@code value.converter} or {@code key.converter}, with its own
 * settings.
 */
final class RecordConverter {

    private final String setting;
    private final SupportedConverter converter;
    private final Map<String, String> settings;

    private RecordConverter(
            String setting, SupportedConverter converter, Map<String, String> settings) {
        this.setting = setting;
        this.converter = converter;
        this.settings = settings;
    }

    /** The converter {@code setting} names in {@code props}, if it's one the connector knows. */
    static Optional<RecordConverter> of(String setting, Map<String, ?> props) {
        Object name = props.get(setting);
        Optional<SupportedConverter> converter =
                SupportedConverter.of(name == null ? null : name.toString());
        if (converter.isEmpty()) {
            return Optional.empty();
        }
        String prefix = setting + ".";
        // Connect passes null values through, so this isn't Map.copyOf
        Map<String, String> settings = new HashMap<>();
        props.forEach(
                (k, v) -> {
                    if (k.startsWith(prefix)) {
                        settings.put(
                                k.substring(prefix.length()),
                                v == null ? null : v.toString().trim());
                    }
                });
        return Optional.of(
                new RecordConverter(
                        setting, converter.get(), Collections.unmodifiableMap(settings)));
    }

    SupportedConverter converter() {
        return converter;
    }

    /** A boolean setting of the converter, as Kafka's {@code ConfigDef} reads one. */
    boolean flag(String name, boolean defaultValue) {
        String value = settings.get(name);
        return value == null || value.isEmpty() ? defaultValue : Boolean.parseBoolean(value);
    }

    /** The connector setting that sets the converter's own {@code name}. */
    String setting(String name) {
        return setting + "." + name;
    }

    @Override
    public String toString() {
        return converter.className();
    }
}
