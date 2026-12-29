package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import org.apache.kafka.connect.data.Schema;

// The record is exact as built; a converter that writes it lossily would break that silently, row
// by row. A connector without the converters it needs is refused by the settings rules.
final class ConverterCapabilityRule extends AbstractRule<ColumnOfTable> {

    ConverterCapabilityRule() {
        super(
                "column.converter-capability",
                Checkpoint.ON_START,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                "the connector's `value.converter`, and `key.converter` for a key column, write a"
                        + " sent column's values exactly");
    }

    @Override
    public Optional<Violation> check(ColumnOfTable c) {
        Column column = c.column();
        ConverterChain converters = c.format().converters();
        if (!column.isSelected() || converters.refusal(column.type()).isPresent()) {
            return Optional.empty();
        }
        Schema schema = converters.forColumn(column.name(), column.type()).schema();
        Optional<Violation> value =
                c.format()
                        .valueConverter()
                        .flatMap(
                                v -> limit(column, v, schema, "", earlierColumns(c, name -> true)));
        if (value.isPresent() || !c.format().isKeyColumn(column.name())) {
            return value;
        }
        return c.format()
                .keyConverter()
                .flatMap(
                        k ->
                                limit(
                                        column,
                                        k,
                                        schema,
                                        " in the key",
                                        earlierColumns(c, c.format()::isKeyColumn)));
    }

    // The sent columns before this one in the same record (the value, or the key), in table
    // order, with their schemas: some converters can't write two columns together.
    private static Map<String, Schema> earlierColumns(ColumnOfTable c, Predicate<String> inRecord) {
        ConverterChain converters = c.format().converters();
        Map<String, Schema> earlier = new LinkedHashMap<>();
        for (Column other : c.table().columns()) {
            if (other.name().equals(c.column().name())) {
                break;
            }
            if (other.isSelected()
                    && inRecord.test(other.name())
                    && converters.refusal(other.type()).isEmpty()) {
                earlier.put(
                        other.name(), converters.forColumn(other.name(), other.type()).schema());
            }
        }
        return earlier;
    }

    private Optional<Violation> limit(
            Column column,
            RecordConverter converter,
            Schema schema,
            String where,
            Map<String, Schema> earlierColumns) {
        return ConverterLimits.of(converter, column.name(), schema)
                .or(() -> ConverterLimits.inRecord(converter, schema, earlierColumns))
                .flatMap(
                        limit ->
                                violation(
                                        "column "
                                                + column.name()
                                                + " ("
                                                + column.type()
                                                + ") can't be written exactly"
                                                + where
                                                + " by "
                                                + converter
                                                + ": "
                                                + limit));
    }
}
