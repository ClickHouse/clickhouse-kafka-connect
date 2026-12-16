package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists the part-name check, then exactly the row rules, in the order they run. */
class ReadResultRulesPageTest {

    @Test
    void rowRulesArePublished() {
        List<String> page = RulesPage.ids("Read result");
        assertEquals(
                ReadResultRules.ROW.stream()
                        .map(ReadResultRules.RowRule::id)
                        .collect(Collectors.toList()),
                page.subList(2, page.size()));
        assertEquals(ReadResultRules.PART_NAME_ID, page.get(1));
    }
}
