package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** TRUNCATE and DROP PARTITION stop the connector for now (hld-v4 §8.9, §8.16). */
class PartitionDropRuleTest {

    private static Optional<Violation> check(String query, String version) {
        return new PartitionDropRule()
                .check(
                        Cycles.of()
                                .server(version, "26.8")
                                .statements(List.of(new LoggedStatement(query, "default")))
                                .build());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "TRUNCATE TABLE shop.orders",
                "ALTER TABLE shop.orders DROP PARTITION 202611",
                "ALTER TABLE shop.orders DETACH PARTITION 202611",
                "ALTER TABLE shop.orders MOVE PARTITION 202611 TO TABLE shop.archive",
                "ALTER TABLE shop.orders REPLACE PARTITION 202611 FROM shop.staging"
            })
    void statementsThatTakeCommittedRowsAwayStopOnEveryVersion(String query) {
        for (String version : List.of("25.8.3.1", "26.8.1.1")) {
            Violation violation = check(query, version).orElseThrow();
            assertEquals("runtime.partition-drop", violation.ruleId());
            assertEquals(ReasonCode.PARTITION_DROP, violation.reason());
            assertTrue(violation.message().contains(query), violation.message());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE shop.orders DROP PART 'all_3_3_0'",
                "ALTER TABLE shop.orders ATTACH PARTITION 1 FROM shop.staging",
                "TRUNCATE TABLE shop.staging",
                "ALTER TABLE shop.archive MOVE PARTITION 1 TO TABLE shop.orders"
            })
    void otherStatementsDoNotStopAsADrop(String query) {
        assertEquals(Optional.empty(), check(query, "26.8.1.1"));
    }
}
