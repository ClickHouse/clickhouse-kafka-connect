package com.clickhouse.kafka.connect.source.validation.rules.table;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import com.clickhouse.kafka.connect.source.model.Rule;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists exactly the table and column rules, in the order they run. */
class TableRulesPageTest {

    @Test
    void tableRulesArePublished() {
        List<String> ids = new ArrayList<>(List.of(TableRules.EXISTS_ID));
        ids.addAll(TableRules.TABLE.stream().map(Rule::id).collect(Collectors.toList()));
        assertEquals(ids, RulesPage.ids("Table"));
    }

    @Test
    void columnRulesArePublished() {
        assertEquals(
                TableRules.COLUMN.stream().map(Rule::id).collect(Collectors.toList()),
                RulesPage.ids("Column"));
    }
}
