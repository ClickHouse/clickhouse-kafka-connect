package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.Rule;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class PlanInputRulesTest {

    @Test
    void rulesRunInOrderWithStableIds() {
        assertEquals(
                List.of(
                        "plan.closed-set-cap",
                        "plan.key-is-table-key",
                        "plan.literal-count",
                        "plan.literal-is-plain",
                        "plan.edge-predicate"),
                PlanInputRules.ALL.stream().map(Rule::id).collect(Collectors.toList()));
    }

    @Test
    void columnReadsHaveStableIds() {
        assertEquals(
                List.of("read.map-as-entries", "read.text-valid-utf8"),
                ColumnReads.ALL.stream()
                        .map(ColumnReads.ColumnRead::id)
                        .collect(Collectors.toList()));
    }
}
