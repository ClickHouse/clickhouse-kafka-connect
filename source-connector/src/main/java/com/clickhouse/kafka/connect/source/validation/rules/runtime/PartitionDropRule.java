package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.TableStatements.Effect;
import java.util.Optional;

/**
 * {@code TRUNCATE}, {@code DROP|DETACH PARTITION}, {@code REPLACE PARTITION} and a {@code MOVE
 * PARTITION ... TO TABLE} out of the table take whole partitions away: committed plans and
 * delivered sets then point at rows that are gone, and what to send next isn't designed yet, so the
 * connector stops (hld-v4 §8.9, §8.16), on every server version. Positive evidence only, from
 * {@code system.query_log}. Dropping single parts ({@code DROP PART}) is a delete and doesn't stop.
 */
final class PartitionDropRule extends AbstractRule<PollCycle> {

    PartitionDropRule() {
        super(
                "runtime.partition-drop",
                Checkpoint.EACH_POLL,
                Severity.STOP,
                ReasonCode.PARTITION_DROP,
                "no `TRUNCATE`, `DROP`, `DETACH`, `REPLACE` or `MOVE PARTITION` took partitions out"
                        + " of the table since the last check (`system.query_log`)");
    }

    @Override
    public Optional<Violation> check(PollCycle cycle) {
        for (LoggedStatement statement : cycle.statements()) {
            if (TableStatements.effects(statement, cycle.database(), cycle.tableName())
                    .contains(Effect.REMOVES)) {
                return violation(
                        "partitions of "
                                + cycle.database()
                                + "."
                                + cycle.tableName()
                                + " were taken away by "
                                + statement.query()
                                + "; the connector can't yet tell what to send after a"
                                + " truncation or a dropped partition. To go on, reset the"
                                + " connector's offsets and raise epoch to send the table again;"
                                + " a task started within 10 minutes of the statement stops on it"
                                + " again");
            }
        }
        return Optional.empty();
    }
}
