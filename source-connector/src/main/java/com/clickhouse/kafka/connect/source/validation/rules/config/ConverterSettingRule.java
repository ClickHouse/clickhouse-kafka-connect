package com.clickhouse.kafka.connect.source.validation.rules.config;

import com.clickhouse.kafka.connect.source.config.SupportedConverter;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;
import java.util.function.Predicate;

// The column checks know what a converter can't write exactly only for the converters they know,
// and only for one the connector sets itself: the worker's default isn't visible to a connector.
final class ConverterSettingRule extends AbstractRule<ConnectorSettings> {

    private final String setting;
    private final String columns;
    private final Predicate<ConnectorSettings> needed;

    ConverterSettingRule(
            String id,
            String setting,
            String columns,
            String neededWhen,
            Predicate<ConnectorSettings> needed) {
        super(
                id,
                Checkpoint.ON_VALIDATE,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                neededWhen
                        + "`"
                        + setting
                        + "` is set on the connector, to the JSON, JSON Schema, Avro or Protobuf"
                        + " converter");
        this.setting = setting;
        this.columns = columns;
        this.needed = needed;
    }

    String setting() {
        return setting;
    }

    @Override
    public Optional<Violation> check(ConnectorSettings settings) {
        if (!needed.test(settings)) {
            return Optional.empty();
        }
        String converter = settings.get(setting, "").trim();
        if (converter.isEmpty()) {
            return violation(
                    "set "
                            + setting
                            + " on the connector, so the connector can check every "
                            + columns
                            + " can be sent exactly");
        }
        if (SupportedConverter.of(converter).isEmpty()) {
            return violation(
                    setting
                            + " "
                            + converter
                            + " isn't one the connector can check every "
                            + columns
                            + " against; use one of "
                            + SupportedConverter.classNames());
        }
        return Optional.empty();
    }
}
