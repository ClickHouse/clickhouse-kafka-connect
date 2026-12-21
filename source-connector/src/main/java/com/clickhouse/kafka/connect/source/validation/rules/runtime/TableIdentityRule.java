package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

/**
 * The table is the one the task started on: a table dropped and created again under the same name
 * has a new UUID, and its block numbers start again, so the committed progress means nothing there.
 */
final class TableIdentityRule extends AbstractRule<PollCycle> {

    TableIdentityRule() {
        super(
                "runtime.table-identity",
                Checkpoint.EACH_POLL,
                Severity.STOP,
                ReasonCode.SETTINGS,
                "the table's UUID is the one it had when the task started");
    }

    @Override
    public Optional<Violation> check(PollCycle cycle) {
        Optional<String> uuid = cycle.table().table().map(TableInfo::uuid);
        if (uuid.isEmpty() || uuid.get().equals(cycle.uuidAtStart())) {
            return Optional.empty();
        }
        return violation(
                "table "
                        + cycle.table().name()
                        + " was created again (its UUID changed from "
                        + cycle.uuidAtStart()
                        + " to "
                        + uuid.get()
                        + "): the committed progress belongs to the old table, so reset the"
                        + " connector's offsets and raise epoch to send the new one");
    }
}
