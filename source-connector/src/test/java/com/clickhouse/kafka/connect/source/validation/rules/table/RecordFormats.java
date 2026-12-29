package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import java.util.HashMap;
import java.util.Map;

/** Record formats built from connector settings, as the connector and its tasks build them. */
public final class RecordFormats {

    private RecordFormats() {}

    /** The built-in converters with the default modes, and no value converter of its own. */
    public static RecordFormat builtIn() {
        return of(Map.of());
    }

    /** The built-in converters with the modes and value converter these settings choose. */
    public static RecordFormat of(Map<String, String> settings) {
        SourceConfig config = config(settings);
        return RecordFormat.of(ConnectorFactory.converters(config), config);
    }

    /** These converters, and no value converter of its own. */
    public static RecordFormat of(ConverterChain converters) {
        return RecordFormat.of(converters, config(Map.of()));
    }

    private static SourceConfig config(Map<String, String> settings) {
        Map<String, String> props = new HashMap<>(settings);
        props.put(SourceConfig.URL, "https://ch.example.com:8443");
        props.put(SourceConfig.DATABASE, "shop");
        props.put(SourceConfig.TABLE, "orders");
        return new SourceConfig(props);
    }
}
