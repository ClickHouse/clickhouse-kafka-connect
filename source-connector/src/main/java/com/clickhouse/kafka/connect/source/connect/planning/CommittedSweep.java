package com.clickhouse.kafka.connect.source.connect.planning;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.List;
import java.util.Optional;

/**
 * What one read of the offsets shows of a partition's sweep: nothing committed, its committed
 * plans, or a state no complete transaction leaves (unsettled), which a later read resolves.
 */
final class CommittedSweep {

    private static final CommittedSweep NONE = new CommittedSweep(List.of(), null);

    private final List<Plan> plans;
    private final String unsettled;

    private CommittedSweep(List<Plan> plans, String unsettled) {
        this.plans = plans;
        this.unsettled = unsettled;
    }

    static CommittedSweep none() {
        return NONE;
    }

    /** Every plan of the sweep, by plan index. */
    static CommittedSweep plans(List<Plan> plans) {
        if (plans.isEmpty()) {
            throw new IllegalArgumentException("a committed sweep has a plan");
        }
        return new CommittedSweep(List.copyOf(plans), null);
    }

    static CommittedSweep unsettled(String why) {
        return new CommittedSweep(List.of(), why);
    }

    boolean isUnsettled() {
        return unsettled != null;
    }

    /** The committed plans; empty when nothing is committed or the read is unsettled. */
    Optional<List<Plan>> plans() {
        return plans.isEmpty() ? Optional.empty() : Optional.of(plans);
    }

    /** Why the read is unsettled. */
    String why() {
        return unsettled;
    }

    @Override
    public String toString() {
        return isUnsettled() ? "unsettled: " + unsettled : plans.isEmpty() ? "none" : "" + plans;
    }
}
