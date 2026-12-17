package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.TableStatements.Effect;
import java.util.EnumSet;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * C24: {@code TableStatements} matches the DDL keywords anywhere in the statement text, so {@code
 * DROP PARTITION} or {@code ATTACH PARTITION} inside a string literal or a comment of an unrelated
 * {@code ALTER} on the table reads as a partition drop or attach.
 *
 * <p>Scenario: {@code system.query_log} holds a finished mutation or column change on {@code
 * shop.orders} whose literal or comment contains the phrase (the logging query keeps it, since the
 * text contains PARTITION). {@code PartitionDropRule} would stop every task started within 10
 * minutes with {@code PARTITION_DROP}; {@code AttachRule} likewise with {@code ATTACH}.
 *
 * <p>Fails until C24 is fixed.
 */
class C24StatementLiteralFalseDropReproTest {

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ALTER TABLE shop.orders UPDATE note = 'drop partition failed' WHERE id = 1",
                "ALTER TABLE shop.orders ADD COLUMN c String DEFAULT 'DROP PARTITION'",
                "ALTER TABLE shop.orders DELETE WHERE note = 'it''s a detach partition'",
                "ALTER TABLE shop.orders UPDATE n = 1 /* not a drop partition */ WHERE id = 1",
                "ALTER TABLE shop.orders UPDATE note = 'attach partition 1' WHERE id = 2"
            })
    void keywordsInsideLiteralsAndCommentsHaveNoEffect(String query) {
        Set<Effect> effects =
                TableStatements.effects(new LoggedStatement(query, "default"), "shop", "orders");
        assertEquals(
                EnumSet.noneOf(Effect.class),
                effects,
                "C24: a partition keyword inside a string literal or comment was read as "
                        + effects
                        + " for: "
                        + query);
    }
}
