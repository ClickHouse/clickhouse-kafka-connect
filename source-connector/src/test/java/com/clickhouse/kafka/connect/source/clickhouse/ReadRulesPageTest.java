package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.RulesPage;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** docs/rules.md lists exactly the column-read rules, in the order they run. */
class ReadRulesPageTest {

    @Test
    void columnReadsArePublished() {
        assertEquals(
                ColumnReads.ALL.stream()
                        .map(ColumnReads.ColumnRead::id)
                        .collect(Collectors.toList()),
                RulesPage.ids("Column read"));
    }
}
