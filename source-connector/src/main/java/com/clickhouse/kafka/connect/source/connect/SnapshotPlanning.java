package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.ClosedSet;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedPlan;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * The snapshot's plans, one sweep per partition: those already committed, kept as they are, and new
 * ones for the rest, planned from the index marks and checked before they're frozen.
 */
final class SnapshotPlanning {

    private final MetadataSource metadata;
    private final PlanAdoption adoption;
    private final Validators validators;
    private final long maxRows;
    private final Function<String, List<SlotProgress>> delivered;
    private final Function<String, Optional<List<Plan>>> handedOut;
    private final Function<String, IntervalSet> rounds;

    /**
     * @param delivered every slot's committed progress in a partition
     * @param handedOut the snapshot plans of a partition the last task configs held
     * @param rounds the closed sets of a partition's catch-up rounds: a new snapshot plan leaves
     *     them out
     */
    SnapshotPlanning(
            MetadataSource metadata,
            PlanAdoption adoption,
            Validators validators,
            long maxRows,
            Function<String, List<SlotProgress>> delivered,
            Function<String, Optional<List<Plan>>> handedOut,
            Function<String, IntervalSet> rounds) {
        this.rounds = rounds;
        this.delivered = delivered;
        this.handedOut = handedOut;
        this.metadata = metadata;
        this.adoption = adoption;
        this.validators = validators;
        this.maxRows = maxRows;
    }

    /**
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if a new plan
     *     can't be read, with every problem, or a committed sweep can't be adopted
     */
    List<Plan> plans() {
        List<List<String>> keyColumns = keyColumns(metadata);
        TilePlanner planner = new TilePlanner(maxRows);
        List<Plan> plans = new ArrayList<>();
        List<Violation> problems = new ArrayList<>();
        for (ClosedSet closed : ClosedSet.of(metadata.activeParts())) {
            Optional<List<Plan>> committed =
                    adoption.committed(closed.partition(), Plan.SNAPSHOT_SWEEP);
            if (committed.isPresent()) {
                plans.addAll(committed.get());
                continue;
            }
            Optional<List<Plan>> previous = stillValid(handedOut.apply(closed.partition()));
            if (previous.isPresent()) {
                plans.addAll(previous.get());
                continue;
            }
            IntervalSet closedSet = undelivered(closed);
            if (closedSet.isEmpty()) {
                continue;
            }
            List<Plan> fresh =
                    planner.plan(
                            closed.partition(),
                            Plan.SNAPSHOT_SWEEP,
                            closedSet,
                            keyColumns,
                            metadata.marks(closed.parts(), keyColumns.size()),
                            closed.fingerprints());
            for (Plan plan : fresh) {
                PlannedPlan subject =
                        new PlannedPlan(
                                plan,
                                maxRows,
                                OffsetCodec.planEntryBytes(plan),
                                OffsetCodec.MAX_VALUE_BYTES);
                problems.addAll(validators.get(ValidatorKey.PLAN).validate(subject).violations());
            }
            plans.addAll(fresh);
        }
        Enforcer.atStart().enforce(ValidationReport.of(problems));
        return plans;
    }

    // The old generation may be committing the plan it holds right now: hand it out again rather
    // than a new cut, unless a slot delivered one of its blocks since, or a round holds one.
    private Optional<List<Plan>> stillValid(Optional<List<Plan>> previous) {
        return previous.filter(
                plans -> {
                    Plan any = plans.get(0);
                    return ClosedSetCheck.overlap(any.closedSet(), delivered.apply(any.partition()))
                                    .isEmpty()
                            && any.closedSet().intersect(rounds.apply(any.partition())).isEmpty();
                });
    }

    // A partition planned again before any of its tiles committed: the slots may have delivered
    // some of its blocks since the last plan, and those are theirs now; a round's are the round's.
    private IntervalSet undelivered(ClosedSet closed) {
        IntervalSet blocks = closed.blocks().minus(rounds.apply(closed.partition()));
        for (SlotProgress slot : delivered.apply(closed.partition())) {
            blocks = blocks.minus(slot.deliveredWithin(blocks));
        }
        return blocks;
    }

    // the table's own spelling of each key expression, with the index's type for it; the index
    // holds the primary key, which may be a prefix of the sort key
    static List<List<String>> keyColumns(MetadataSource metadata) {
        List<String> expressions =
                metadata.snapshot().table().orElseThrow().sortingKeyExpressions();
        List<List<String>> types = metadata.sortKey();
        if (types.size() > expressions.size()) {
            throw new IllegalStateException(
                    "sort key " + expressions + " doesn't match the index columns " + types);
        }
        List<List<String>> columns = new ArrayList<>();
        for (int i = 0; i < types.size(); i++) {
            columns.add(List.of(expressions.get(i), types.get(i).get(1)));
        }
        return columns.subList(0, TilePlanner.keyPrefix(columns));
    }
}
