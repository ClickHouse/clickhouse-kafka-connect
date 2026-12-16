package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists exactly the row rules after the result-type rule, in the order they run. */
class ReadResultRulesPageTest {

    @Test
    void rowRulesArePublished() {
        List<String> page = RulesPage.ids("Read result");
        assertEquals(
                ReadResultRules.ROW.stream()
                        .map(ReadResultRules.RowRule::id)
                        .collect(Collectors.toList()),
                page.subList(1, page.size()));
    }
}
