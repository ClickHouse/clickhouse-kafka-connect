package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import com.clickhouse.kafka.connect.source.model.Rule;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists exactly the plan-input and column-read rules, in the order they run. */
class ReadRulesPageTest {

    @Test
    void planInputRulesArePublished() {
        assertEquals(
                PlanInputRules.ALL.stream().map(Rule::id).collect(Collectors.toList()),
                RulesPage.ids("Plan input"));
    }

    @Test
    void columnReadsArePublished() {
        assertEquals(
                ColumnReads.ALL.stream()
                        .map(ColumnReads.ColumnRead::id)
                        .collect(Collectors.toList()),
                RulesPage.ids("Column read"));
    }

    @Test
    void resultTypesComeFirstInReadResult() {
        assertEquals(ResultTypes.ID, RulesPage.ids("Read result").get(0));
    }
}
