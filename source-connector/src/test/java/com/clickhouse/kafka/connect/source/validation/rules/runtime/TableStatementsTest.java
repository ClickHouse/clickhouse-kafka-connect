package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.TableStatements.Effect;
import java.util.EnumSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableStatementsTest {

    private static Set<Effect> effects(String query) {
        return effects(query, "default");
    }

    private static Set<Effect> effects(String query, String currentDatabase) {
        return TableStatements.effects(
                new LoggedStatement(query, currentDatabase), "shop", "orders");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE shop.orders ATTACH PARTITION 202611 FROM shop.staging",
                "alter table `shop`.`orders` attach partition tuple() from staging",
                "ALTER TABLE shop.orders ATTACH PART 'all_5_5_0'",
                "ALTER TABLE shop.orders ON CLUSTER c ATTACH PARTITION ID '1' FROM other.t",
                "/* load */ ALTER TABLE \"shop\".\"orders\" ATTACH PARTITION 1 FROM x",
                "ALTER TABLE other.t MOVE PARTITION 1 TO TABLE shop.orders"
            })
    void statementsThatPutPartsIntoTheTableAttach(String query) {
        assertEquals(EnumSet.of(Effect.ATTACHES), effects(query));
    }

    @Test
    void anUnqualifiedNameIsInTheSessionDatabase() {
        assertEquals(
                EnumSet.of(Effect.ATTACHES),
                effects("ALTER TABLE orders ATTACH PARTITION 1 FROM staging", "shop"));
        assertEquals(
                EnumSet.noneOf(Effect.class),
                effects("ALTER TABLE orders ATTACH PARTITION 1 FROM staging", "other"));
    }

    @Test
    void replacingAPartitionOfTheTableAttachesAndRemoves() {
        assertEquals(
                EnumSet.of(Effect.ATTACHES, Effect.REMOVES),
                effects("ALTER TABLE shop.orders REPLACE PARTITION 1 FROM shop.staging"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE shop.orders DROP PARTITION 202611",
                "ALTER TABLE shop.orders DETACH PARTITION ID '202611'",
                "ALTER TABLE shop.orders DROP PARTITION 1, DROP PARTITION 2",
                "TRUNCATE TABLE shop.orders",
                "TRUNCATE TABLE IF EXISTS shop.orders",
                "truncate shop.orders",
                "ALTER TABLE shop.orders MOVE PARTITION 1 TO TABLE shop.archive"
            })
    void statementsThatTakePartitionsAwayRemove(String query) {
        assertEquals(EnumSet.of(Effect.REMOVES), effects(query));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE shop.archive ATTACH PARTITION 1 FROM shop.orders",
                "ALTER TABLE shop.archive REPLACE PARTITION 1 FROM shop.orders",
                "ALTER TABLE shop.orders DROP PART 'all_3_3_0'",
                "ALTER TABLE shop.orders DETACH PART 'all_3_3_0'",
                "ALTER TABLE shop.orders DROP DETACHED PARTITION 1",
                "ALTER TABLE shop.orders MOVE PARTITION 1 TO DISK 'cold'",
                "ALTER TABLE shop.orders FREEZE PARTITION 1",
                "ALTER TABLE shop.orders DELETE WHERE id = 1",
                "TRUNCATE TABLE shop.orders_old",
                "ALTER TABLE shop.orders_old DROP PARTITION 1"
            })
    void otherStatementsLeaveTheTablesPartsAlone(String query) {
        assertEquals(EnumSet.noneOf(Effect.class), effects(query));
    }

    @Test
    void aStatementWhoseTargetCantBeReadCountsAgainstTheTable() {
        assertEquals(
                EnumSet.of(Effect.ATTACHES, Effect.REMOVES),
                effects("WITH x AS (SELECT 1) ALTER TABLE shop.orders REPLACE PARTITION 1 FROM y"));
    }
}
