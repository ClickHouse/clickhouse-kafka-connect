package com.clickhouse.kafka.connect.source.validation.rules.read;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The read rules run in a fixed order with stable ids. */
class ReadRulesTest {

    private static List<String> ids(Validator<?> validator) {
        return validator.rules().stream().map(Rule::id).collect(Collectors.toList());
    }

    @Test
    void queryInputRulesRunInOrder() {
        List<String> ids = ids(ReadRules.queryInput());
        assertEquals(
                List.of(
                        "plan.closed-set-cap",
                        "plan.key-is-table-key",
                        "plan.literal-count",
                        "plan.literal-is-plain",
                        "plan.edge-predicate"),
                ids);
    }

    @Test
    void resultRulesRunInOrder() {
        List<String> ids = new ArrayList<>(ids(ReadRules.result()));
        ids.addAll(ids(ReadRules.partName()));
        ids.addAll(ids(ReadRules.row()));
        assertEquals(
                List.of(
                        "result.columns-as-at-task-start",
                        "row.part-name",
                        "row.in-partition",
                        "row.inside-part-range",
                        "row.block-required",
                        "row.unique"),
                ids);
    }
}
