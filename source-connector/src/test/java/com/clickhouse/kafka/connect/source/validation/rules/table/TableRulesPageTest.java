package com.clickhouse.kafka.connect.source.validation.rules.table;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists exactly the table and column rules, in the order they run. */
class TableRulesPageTest {

    @Test
    void tableRulesArePublished() {
        List<String> ids =
                TableRules.table().rules().stream().map(Rule::id).collect(Collectors.toList());
        assertEquals(ids, RulesPage.ids("Table"));
    }

    @Test
    void columnRulesArePublished() {
        assertEquals(
                TableRules.column().rules().stream().map(Rule::id).collect(Collectors.toList()),
                RulesPage.ids("Column"));
    }
}
