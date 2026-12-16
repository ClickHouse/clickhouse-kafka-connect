package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * How a column reaches Kafka: the converters give it its Connect schema, then Kafka Connect's value
 * and key converters write the bytes. Only converters set on the connector are known; the worker's
 * own defaults aren't visible to a connector, and the settings rules refuse to start without them.
 */
public final class RecordFormat {

    static final String VALUE_CONVERTER = "value.converter";
    static final String KEY_CONVERTER = "key.converter";

    private final ConverterChain converters;
    private final Optional<RecordConverter> valueConverter;
    private final Optional<RecordConverter> keyConverter;
    private final Set<String> keyColumns;

    private RecordFormat(
            ConverterChain converters,
            Optional<RecordConverter> valueConverter,
            Optional<RecordConverter> keyConverter,
            Set<String> keyColumns) {
        this.converters = Objects.requireNonNull(converters);
        this.valueConverter = valueConverter;
        this.keyConverter = keyConverter;
        this.keyColumns = Set.copyOf(keyColumns);
    }

    /**
     * The converters the connector uses, and the value and key converters and key columns its
     * settings choose.
     */
    public static RecordFormat of(ConverterChain converters, SourceConfig config) {
        Map<String, Object> props = config.originals();
        return new RecordFormat(
                converters,
                RecordConverter.of(VALUE_CONVERTER, props),
                RecordConverter.of(KEY_CONVERTER, props),
                new HashSet<>(config.recordKeyColumns()));
    }

    ConverterChain converters() {
        return converters;
    }

    /** The connector's own value converter, if it sets one the connector knows. */
    Optional<RecordConverter> valueConverter() {
        return valueConverter;
    }

    /** The connector's own key converter, if it sets one the connector knows. */
    Optional<RecordConverter> keyConverter() {
        return keyConverter;
    }

    /** Whether the record key holds this column's values too. */
    boolean isKeyColumn(String column) {
        return keyColumns.contains(column);
    }
}
