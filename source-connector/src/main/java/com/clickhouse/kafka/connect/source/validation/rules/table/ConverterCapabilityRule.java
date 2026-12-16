package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

// The record is exact as built; a value converter that writes it lossily would break that silently,
// row by row. Only the connector's own value.converter is known: the worker's default isn't
// visible.
final class ConverterCapabilityRule extends AbstractRule<ColumnOfTable> {

    ConverterCapabilityRule() {
        super(
                "column.converter-capability",
                Checkpoint.ON_START,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                "the connector's `value.converter` writes a sent column's values exactly");
    }

    @Override
    public Optional<Violation> check(ColumnOfTable c) {
        Column column = c.column();
        ConverterChain converters = c.format().converters();
        if (!column.isSelected() || converters.refusal(column.type()).isPresent()) {
            return Optional.empty();
        }
        return ConverterLimits.of(
                        c.format(), converters.forColumn(column.name(), column.type()).schema())
                .flatMap(
                        limit ->
                                violation(
                                        "column "
                                                + column.name()
                                                + " ("
                                                + column.type()
                                                + ") can't be written exactly by "
                                                + c.format().valueConverter().orElseThrow()
                                                + ": "
                                                + limit));
    }
}
