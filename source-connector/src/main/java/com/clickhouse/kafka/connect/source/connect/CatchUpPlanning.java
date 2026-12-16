package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.plan.Backlog;
import com.clickhouse.kafka.connect.source.plan.CatchUpPlanner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedPlan;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The catch-up rounds each generation of task configs holds (hld-v4 §8.3 "Catch-up rounds"): the
 * committed rounds of every active partition, as committed; the rounds handed out last with nothing
 * committed, again, less any block a slot delivered or a committed sweep holds since; and a new
 * round for each partition whose backlog is due. New rounds are planned, and asked for by the
 * running check, at most once per {@code catchup.min.interval.ms}.
 *
 * <p>What the connector reads comes before Connect fences the tasks, so it is a hint: the tasks
 * check after fencing that no closed set holds a delivered block and that no committed round is
 * missing from their generation.
 */
final class CatchUpPlanning {

    private static final Logger LOG = LoggerFactory.getLogger(CatchUpPlanning.class);
    private static final long NEVER = -1;

    private final MetadataSource metadata;
    private final OffsetStorageReader offsets;
    private final String table;
    private final PlanAdoption adoption;
    private final Validators validators;
    private final CatchUpPlanner planner;
    private final long maxRows;
    private final long minBlocks;
    private final long minIntervalMs;
    private final boolean incremental;
    private final LongSupplier clock;
    private final AtomicLong lastRoundAt = new AtomicLong(NEVER);
    private final AtomicLong lastRequestAt = new AtomicLong(NEVER);
    // a partition's backlog no round could be cut from, by its blocks then
    private final Map<String, Long> unplannable = new ConcurrentHashMap<>();
    private final Set<String> capped = ConcurrentHashMap.newKeySet();

    CatchUpPlanning(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            String table,
            PlanAdoption adoption,
            Validators validators,
            LongSupplier clock) {
        this.metadata = metadata;
        this.offsets = offsets;
        this.table = table;
        this.adoption = adoption;
        this.validators = validators;
        this.maxRows = config.maxRowsPerTransaction();
        this.minBlocks = config.catchUpMinBlocks();
        this.minIntervalMs = config.catchUpMinIntervalMs();
        this.planner =
                new CatchUpPlanner(
                        config.catchUpMinBlocks(),
                        config.catchUpRoundMinRows(),
                        config.maxRowsPerTransaction());
        this.incremental = config.mode() == Mode.INCREMENTAL;
        this.clock = clock;
    }

    /**
     * The rounds to hand out again, before the snapshot is planned: every committed round of the
     * active partitions, and the rounds handed out last that committed nothing, less the blocks a
     * slot delivered or a committed round holds since (dropped when nothing is left).
     *
     * @param handedOut the rounds the last task configs held
     * @throws IdentityConflictException if a committed round holds a block a slot delivered or
     *     another committed round holds: those rows were sent twice
     */
    Rounds known(
            List<Part> activeParts,
            List<Plan> handedOut,
            Function<String, List<SlotProgress>> delivered) {
        Map<String, List<Integer>> found =
                adoption.committedRounds(ClosedSetCheck.roundsNotHandedOut(Map.of(), activeParts));
        List<Plan> committed = new ArrayList<>();
        Set<UnitRef> done = new HashSet<>();
        Map<String, IntervalSet> committedSets = new TreeMap<>();
        found.forEach(
                (partition, sweeps) -> {
                    for (int sweep : sweeps) {
                        for (Plan plan : adoption.committed(partition, sweep).orElse(List.of())) {
                            requireOwnBlocks(plan, committedSets, delivered);
                            committedSets.merge(partition, plan.closedSet(), IntervalSet::union);
                            committed.add(plan);
                            done.addAll(adoption.doneUnits(plan));
                        }
                    }
                });
        List<Plan> again = new ArrayList<>();
        for (Plan plan : handedOut) {
            boolean active = isActive(plan, activeParts);
            boolean nowCommitted =
                    found.getOrDefault(plan.partition(), List.of()).contains(plan.sweep());
            if (!active || nowCommitted) {
                continue;
            }
            IntervalSet taken =
                    ClosedSetCheck.overlap(plan.closedSet(), delivered.apply(plan.partition()))
                            .union(
                                    plan.closedSet()
                                            .intersect(
                                                    committedSets.getOrDefault(
                                                            plan.partition(),
                                                            IntervalSet.empty())));
            without(plan, taken).ifPresent(again::add);
        }
        return new Rounds(committed, again, done);
    }

    /**
     * New rounds for every partition whose backlog is due, unless a round was planned less than
     * {@code catchup.min.interval.ms} ago. In {@code incremental} mode none is planned before the
     * start set is committed, and none holds a block of it.
     *
     * @param handedOut every other plan the new task configs hold: a round leaves their closed sets
     *     out and takes the sweep above theirs
     */
    List<Plan> fresh(
            List<Part> activeParts,
            List<Plan> handedOut,
            Function<String, List<SlotProgress>> delivered) {
        long now = clock.getAsLong();
        if (tooSoon(lastRoundAt.get(), now)) {
            return List.of();
        }
        Optional<Function<String, IntervalSet>> owned = owned(handedOut);
        if (owned.isEmpty()) {
            return List.of();
        }
        Map<String, List<Integer>> sweeps = sweepsOf(handedOut);
        List<Plan> rounds = new ArrayList<>();
        Backlog.of(activeParts, owned.get(), delivered)
                .forEach(
                        (partition, backlog) ->
                                nextRound(backlog, sweeps)
                                        .ifPresent(
                                                sweep ->
                                                        planRound(backlog, sweep)
                                                                .ifPresent(rounds::add)));
        if (!rounds.isEmpty()) {
            lastRoundAt.set(now);
        }
        return rounds;
    }

    /**
     * Why the tasks need new configs for a round, if a partition's backlog is due one now: read
     * from {@code system.parts} and the slots' committed progress. Counts as a request, so the next
     * one comes at least {@code catchup.min.interval.ms} later.
     *
     * @param handedOut every plan the running task configs hold
     */
    Optional<String> due(List<Plan> handedOut, Function<String, List<SlotProgress>> delivered) {
        long now = clock.getAsLong();
        if (tooSoon(Math.max(lastRoundAt.get(), lastRequestAt.get()), now)) {
            return Optional.empty();
        }
        Optional<Function<String, IntervalSet>> owned = owned(handedOut);
        if (owned.isEmpty()) {
            return Optional.empty();
        }
        Map<String, List<Integer>> sweeps = sweepsOf(handedOut);
        for (Backlog backlog :
                Backlog.of(metadata.activeParts(), owned.get(), delivered).values()) {
            OptionalInt sweep = nextRound(backlog, sweeps);
            if (sweep.isPresent()) {
                lastRequestAt.set(now);
                return Optional.of(
                        "partition "
                                + backlog.partition()
                                + " has a backlog of "
                                + backlog
                                + ", read as catch-up round "
                                + sweep.getAsInt());
            }
        }
        return Optional.empty();
    }

    // the round a due backlog gets, if the partition has one left and a round can be cut from it
    private OptionalInt nextRound(Backlog backlog, Map<String, List<Integer>> sweeps) {
        String partition = backlog.partition();
        Long failedAt = unplannable.get(partition);
        if (!planner.due(backlog)
                || (failedAt != null && backlog.blocks() < failedAt + minBlocks)) {
            return OptionalInt.empty();
        }
        OptionalInt sweep = CatchUpPlanner.nextRound(sweeps.getOrDefault(partition, List.of()));
        if (sweep.isEmpty() && capped.add(partition)) {
            LOG.warn(
                    "partition {} has a backlog of {}, but its {} catch-up rounds are used up; its"
                            + " slots read it",
                    partition,
                    backlog,
                    Plan.LAST_ROUND);
        }
        return sweep;
    }

    private Optional<Plan> planRound(Backlog backlog, int sweep) {
        List<List<String>> keyColumns = SnapshotPlanning.keyColumns(metadata);
        Optional<Plan> round =
                planner.plan(
                        backlog,
                        sweep,
                        keyColumns,
                        parts -> metadata.marks(parts, keyColumns.size()));
        if (round.isEmpty()) {
            unplannable.put(backlog.partition(), backlog.blocks());
            LOG.info(
                    "partition {} has a backlog of {}, but no catch-up round can be cut from it;"
                            + " its slots read it",
                    backlog.partition(),
                    backlog);
            return Optional.empty();
        }
        Plan plan = round.get();
        PlannedPlan subject =
                new PlannedPlan(
                        plan,
                        maxRows,
                        OffsetCodec.planEntryBytes(plan),
                        OffsetCodec.MAX_VALUE_BYTES);
        Enforcer.atStart()
                .enforce(
                        ValidationReport.of(
                                validators.get(ValidatorKey.PLAN).validate(subject).violations()));
        unplannable.remove(backlog.partition());
        LOG.info(
                "partition {} has a backlog of {}: catch-up round {} reads blocks {} in {} units",
                backlog.partition(),
                backlog,
                sweep,
                plan.closedSet(),
                plan.units().size());
        return round;
    }

    // every closed set of the plans, and the start set in incremental mode; none before the start
    // set is committed, as nothing is sent before then
    private Optional<Function<String, IntervalSet>> owned(List<Plan> plans) {
        Map<String, IntervalSet> closed = TaskAssignment.closedSetsOf(plans);
        StartSet start = StartSet.of(Map.of());
        if (incremental) {
            Map<String, Object> key = OffsetKeys.start(table);
            Map<String, Object> value = offsets.offset(key);
            if (value == null) {
                return Optional.empty();
            }
            start = OffsetCodec.decodeStart(key, value);
        }
        StartSet startSet = start;
        return Optional.of(
                partition ->
                        closed.getOrDefault(partition, IntervalSet.empty())
                                .union(startSet.blocks(partition)));
    }

    private boolean tooSoon(long last, long now) {
        return last != NEVER && now - last < minIntervalMs;
    }

    private static Map<String, List<Integer>> sweepsOf(List<Plan> plans) {
        Map<String, List<Integer>> sweeps = new TreeMap<>();
        for (Plan plan : plans) {
            sweeps.computeIfAbsent(plan.partition(), p -> new ArrayList<>()).add(plan.sweep());
        }
        return sweeps;
    }

    private static boolean isActive(Plan plan, List<Part> activeParts) {
        return activeParts.stream().anyMatch(p -> p.partitionId().equals(plan.partition()));
    }

    // a committed round's blocks are nobody else's: a slot that delivered one, or another round
    // that holds one, sent its rows twice
    private static void requireOwnBlocks(
            Plan plan,
            Map<String, IntervalSet> committedSets,
            Function<String, List<SlotProgress>> delivered) {
        IntervalSet slots =
                ClosedSetCheck.overlap(plan.closedSet(), delivered.apply(plan.partition()));
        IntervalSet rounds =
                plan.closedSet()
                        .intersect(
                                committedSets.getOrDefault(plan.partition(), IntervalSet.empty()));
        if (!slots.isEmpty() || !rounds.isEmpty()) {
            throw new IdentityConflictException(
                    "committed catch-up round "
                            + plan.sweep()
                            + " of partition "
                            + plan.partition()
                            + " holds blocks "
                            + slots.union(rounds)
                            + " that its slots delivered or another round holds: they were sent"
                            + " twice");
        }
    }

    /** The round less {@code taken}, keeping its tiles: they cover every key whatever the set. */
    static Optional<Plan> without(Plan round, IntervalSet taken) {
        if (taken.isEmpty()) {
            return Optional.of(round);
        }
        IntervalSet left = round.closedSet().minus(taken);
        if (left.rangeCount() > ReadUnit.MAX_CLOSED_SET_RANGES) {
            // nothing of it is committed, so its blocks simply go back to their slots
            LOG.info(
                    "catch-up round {} of partition {} is dropped: without blocks {} its closed set"
                            + " has more than {} ranges",
                    round.sweep(),
                    round.partition(),
                    taken,
                    ReadUnit.MAX_CLOSED_SET_RANGES);
            return Optional.empty();
        }
        if (left.isEmpty()) {
            LOG.info(
                    "catch-up round {} of partition {} is dropped: its slots delivered blocks {}"
                            + " meanwhile, the rest is another sweep's",
                    round.sweep(),
                    round.partition(),
                    taken);
            return Optional.empty();
        }
        LOG.info(
                "catch-up round {} of partition {} is planned again without blocks {}, delivered"
                        + " by their slots or another sweep's meanwhile",
                round.sweep(),
                round.partition(),
                taken);
        return Optional.of(
                Plan.of(
                        round.partition(),
                        round.sweep(),
                        round.index(),
                        left,
                        round.keyColumns(),
                        round.units(),
                        round.partFingerprints()));
    }

    /** The rounds a generation hands out again, and the committed units nobody reads again. */
    static final class Rounds {
        private final List<Plan> committed;
        private final List<Plan> again;
        private final Set<UnitRef> done;

        Rounds(List<Plan> committed, List<Plan> again, Set<UnitRef> done) {
            this.committed = List.copyOf(committed);
            this.again = List.copyOf(again);
            this.done = Set.copyOf(done);
        }

        static Rounds none() {
            return new Rounds(List.of(), List.of(), Set.of());
        }

        /** The blocks of a partition's rounds: a new snapshot plan leaves them out. */
        IntervalSet closedSet(String partition) {
            IntervalSet blocks = IntervalSet.empty();
            for (Plan plan : committed) {
                if (plan.partition().equals(partition)) {
                    blocks = blocks.union(plan.closedSet());
                }
            }
            for (Plan plan : again) {
                if (plan.partition().equals(partition)) {
                    blocks = blocks.union(plan.closedSet());
                }
            }
            return blocks;
        }

        /**
         * Every round, beside the snapshot's plans: a round handed out again leaves out a committed
         * snapshot's blocks.
         *
         * @throws IdentityConflictException if a committed round holds a snapshot plan's block; a
         *     new snapshot plan leaves rounds out, so that plan is committed
         */
        List<Plan> beside(List<Plan> snapshot) {
            Map<String, IntervalSet> snapshotSets = TaskAssignment.closedSetsOf(snapshot);
            List<Plan> rounds = new ArrayList<>();
            for (Plan plan : committed) {
                IntervalSet shared =
                        plan.closedSet()
                                .intersect(
                                        snapshotSets.getOrDefault(
                                                plan.partition(), IntervalSet.empty()));
                if (!shared.isEmpty()) {
                    throw new IdentityConflictException(
                            "committed catch-up round "
                                    + plan.sweep()
                                    + " of partition "
                                    + plan.partition()
                                    + " holds blocks "
                                    + shared
                                    + " of the committed snapshot: they were sent twice");
                }
                rounds.add(plan);
            }
            for (Plan plan : again) {
                without(
                                plan,
                                plan.closedSet()
                                        .intersect(
                                                snapshotSets.getOrDefault(
                                                        plan.partition(), IntervalSet.empty())))
                        .ifPresent(rounds::add);
            }
            return rounds;
        }

        /** Units of committed rounds the offsets hold as done. */
        Set<UnitRef> done() {
            return done;
        }
    }
}
