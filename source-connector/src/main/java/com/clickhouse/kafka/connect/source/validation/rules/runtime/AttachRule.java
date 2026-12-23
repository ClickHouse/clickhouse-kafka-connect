package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.PartName;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.TableStatements.Effect;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * Below {@code fail.on.attach.below.version}, parts attached into the table keep the block numbers
 * their rows had in the table they came from, so their identities collide with rows already sent
 * (hld-v4 §8.2, §8.7 {@code ATTACH}; seen on 25.8: a level-1 part attached as {@code all_4_4_1}
 * holds rows with block numbers 1 and 2).
 *
 * <p>Positive evidence only (regression B6, F2): an {@code ATTACH}, {@code REPLACE} or {@code MOVE
 * ... TO TABLE} statement into the table, or a merged part (level above 0) with rows that a replica
 * created as {@code NewPart} and no replica logged as a merge or mutation result. A downloaded part
 * is not evidence (a lagging replica fetches merged parts), nor is an empty covering part ({@code
 * TRUNCATE} and {@code DROP PARTITION|PART} write those). An attached part of level 0 looks like an
 * insert in the part log; its statement shows it, and a read catches its rows outside their part's
 * block range ({@code RANGE_CHECK}).
 */
final class AttachRule extends AbstractRule<PollCycle> {

    AttachRule() {
        super(
                "runtime.attach",
                Checkpoint.EACH_POLL,
                Severity.STOP,
                ReasonCode.ATTACH,
                "below `fail.on.attach.below.version`, no part was attached into the table since"
                        + " the last check (`system.query_log`, `system.part_log` on every replica)");
    }

    @Override
    public Optional<Violation> check(PollCycle cycle) {
        if (!cycle.attachChecked()) {
            return Optional.empty();
        }
        for (LoggedStatement statement : cycle.statements()) {
            if (TableStatements.effects(statement, cycle.database(), cycle.tableName())
                    .contains(Effect.ATTACHES)) {
                return stop(cycle, "the statement " + statement.query());
            }
        }
        Set<String> produced = new HashSet<>();
        for (PartEvent event : cycle.partEvents()) {
            if (event.type() == PartEvent.Type.MERGE_PARTS
                    || event.type() == PartEvent.Type.MUTATE_PART) {
                produced.add(event.partName());
            }
        }
        for (PartEvent event : cycle.partEvents()) {
            if (event.type() == PartEvent.Type.NEW_PART
                    && event.rows() > 0
                    && PartName.problem(event.partName()).isEmpty()
                    && PartName.parse(event.partName()).level() > 0
                    && !produced.contains(event.partName())) {
                return stop(
                        cycle,
                        "part "
                                + event.partName()
                                + ", a merged part that appeared without a merge");
            }
        }
        return Optional.empty();
    }

    private Optional<Violation> stop(PollCycle cycle, String evidence) {
        return violation(
                "parts were attached into "
                        + cycle.database()
                        + "."
                        + cycle.tableName()
                        + " on ClickHouse "
                        + cycle.serverVersion()
                        + ", below fail.on.attach.below.version "
                        + cycle.attachSafeVersion()
                        + ", where attached rows keep the block numbers of their source table and"
                        + " collide with rows already sent; evidence: "
                        + evidence
                        + ". Reset the connector's offsets and raise epoch to send the table again");
    }
}
