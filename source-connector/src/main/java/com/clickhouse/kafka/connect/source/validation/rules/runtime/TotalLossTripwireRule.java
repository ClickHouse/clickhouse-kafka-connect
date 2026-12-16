package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

/**
 * Offsets missing while the topic already holds this epoch's records: the offsets were lost, or the
 * offsets topic changed (implementation-notes item 3). Starting over would send everything again in
 * the snapshot modes and skip every undelivered block in {@code incremental}. A reset done on
 * purpose raises {@code epoch}, so it passes.
 */
final class TotalLossTripwireRule extends AbstractRule<FreshStart> {

    TotalLossTripwireRule() {
        super(
                "start.total-loss-tripwire",
                Checkpoint.ON_START,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "with the tripwire on, a start without committed offsets finds no record of the"
                        + " configured epoch at the end of the topic");
    }

    @Override
    public Optional<Violation> check(FreshStart start) {
        if (start.progressCommitted()
                || start.latestEpochInTopics().isEmpty()
                || start.latestEpochInTopics().getAsLong() < start.epoch()) {
            return Optional.empty();
        }
        return violation(
                "the offsets hold no progress of the table, but topic "
                        + start.topic()
                        + " already holds records of epoch "
                        + start.epoch()
                        + ": the connector's offsets were lost or its offsets topic changed, and"
                        + " starting over would send rows twice or skip them. Restore the offsets,"
                        + " or raise epoch above "
                        + start.latestEpochInTopics().getAsLong()
                        + " to send the table again on purpose");
    }
}
