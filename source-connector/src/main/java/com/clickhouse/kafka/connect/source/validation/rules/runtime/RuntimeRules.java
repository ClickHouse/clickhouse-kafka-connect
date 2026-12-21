package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;

/**
 * The checks each task runs on the table while it reads (hld-v4 §8.7), at most once per cycle of
 * the running checks: changes that would break row identity or leave committed progress pointing at
 * nothing stop the task with their reason code. The first problem stops it.
 */
public final class RuntimeRules {

    private RuntimeRules() {}

    /**
     * @param tableChecks the start-time table checks, run again each cycle
     */
    public static Validator<PollCycle> eachPoll(Validator<TableSnapshot> tableChecks) {
        return Validator.first(
                new EligibilityRule(tableChecks),
                new TableIdentityRule(),
                new AttachRule(),
                new PartitionDropRule(),
                new BlockReuseRule());
    }

    /** Before each key slice of a huge block is read: the part is the one its plan was cut from. */
    public static Validator<SliceRead> slicePart() {
        return Validator.first(new SlicePartRule());
    }

    /** At connector start, with the tripwire on: the offsets and the topics agree. */
    public static Validator<FreshStart> freshStart() {
        return Validator.first(new TotalLossTripwireRule());
    }
}
