package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import java.util.Objects;
import java.util.Optional;

/**
 * How a column reaches Kafka: the converters give it its Connect schema, then Kafka Connect's value
 * converter writes the bytes. Only a {@code value.converter} set on the connector is known; the
 * worker's own default isn't visible to a connector, and the settings rules refuse to start without
 * one.
 */
public final class RecordFormat {

    static final String VALUE_CONVERTER = "value.converter";

    private final ConverterChain converters;
    private final Optional<RecordConverter> valueConverter;

    private RecordFormat(ConverterChain converters, Optional<RecordConverter> valueConverter) {
        this.converters = Objects.requireNonNull(converters);
        this.valueConverter = valueConverter;
    }

    /** The converters the connector uses, and the value converter its settings choose. */
    public static RecordFormat of(ConverterChain converters, SourceConfig config) {
        return new RecordFormat(
                converters, RecordConverter.of(VALUE_CONVERTER, config.originals()));
    }

    ConverterChain converters() {
        return converters;
    }

    /** The connector's own value converter, if it sets one the connector knows. */
    Optional<RecordConverter> valueConverter() {
        return valueConverter;
    }
}
