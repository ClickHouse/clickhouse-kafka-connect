package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Decides when a partition's backlog becomes a catch-up round and cuts the round (hld-v4 §8.3
 * "Catch-up rounds"). A round is due only for a large backlog: at least {@code catchup.min.blocks}
 * blocks and {@code catchup.round.min.rows} rows. Its closed set is the backlog of whole parts, in
 * block order, while its key tiles stay one plan of at most {@link Plan#MAX_ROUND_UNITS} units and
 * the set at most {@link ReadUnit#MAX_CLOSED_SET_RANGES} ranges; the rest waits for the next round.
 * The tiles are cut from the parts' own marks, so none holds more than W rows of them, whatever
 * share of each part the backlog is.
 */
public final class CatchUpPlanner {

    // a plan's tiles hold about 0.9 W rows of their parts; this leaves room for a few short ones
    private static final int PLANNED_UNITS = 240;
    private static final int ATTEMPTS = 8;

    private final long minBlocks;
    private final long minRows;
    private final long tileRows;
    private final TilePlanner planner;

    /**
     * @param minBlocks {@code catchup.min.blocks}
     * @param minRows {@code catchup.round.min.rows}
     * @param maxRowsPerTransaction W
     */
    public CatchUpPlanner(long minBlocks, long minRows, long maxRowsPerTransaction) {
        this.minBlocks = minBlocks;
        this.minRows = minRows;
        this.planner = new TilePlanner(maxRowsPerTransaction);
        this.tileRows = TilePlanner.tileRows(maxRowsPerTransaction);
    }

    /**
     * Whether the backlog is large enough for a round, counting only what one round can take: a
     * part larger than a whole round stays with the slots.
     */
    public boolean due(Backlog backlog) {
        long blocks = 0;
        long rows = 0;
        for (Backlog.PartBacklog part : backlog.parts()) {
            if (part.part.rows() <= roundBudget()) {
                blocks += part.blocks;
                rows += part.rows;
            }
        }
        return blocks >= minBlocks && rows >= minRows;
    }

    /**
     * The sweep the partition's next round gets: one above every sweep it has, if that is a round
     * at all; empty once round {@link Plan#LAST_ROUND} exists (I-18).
     */
    public static OptionalInt nextRound(Collection<Integer> sweeps) {
        int last = sweeps.stream().mapToInt(Integer::intValue).max().orElse(Plan.SNAPSHOT_SWEEP);
        return last >= Plan.LAST_ROUND ? OptionalInt.empty() : OptionalInt.of(last + 1);
    }

    /** Rounds 1 to 63 of every active partition, but those handed out, by partition. */
    public static Map<String, List<Integer>> roundsNotHandedOut(
            Map<String, List<Integer>> handedOut, List<Part> activeParts) {
        Map<String, List<Integer>> rounds = new TreeMap<>();
        for (Part part : activeParts) {
            rounds.computeIfAbsent(
                    part.partitionId(),
                    p -> {
                        List<Integer> sweeps = new ArrayList<>();
                        for (int sweep = 1; sweep <= Plan.LAST_ROUND; sweep++) {
                            if (!handedOut.getOrDefault(p, List.of()).contains(sweep)) {
                                sweeps.add(sweep);
                            }
                        }
                        return sweeps;
                    });
        }
        return rounds;
    }

    /**
     * The round's plan, if one can be cut: a table with no key to cut on gets none, and neither
     * does a backlog whose parts each hold more rows than one round.
     *
     * @param keyColumns the key prefix tiles are cut on ({@link TilePlanner#keyPrefix})
     * @param marks the index marks of some parts, in key order
     */
    public Optional<Plan> plan(
            Backlog backlog,
            int sweep,
            List<List<String>> keyColumns,
            Function<Collection<Part>, List<Mark>> marks) {
        if (keyColumns.isEmpty() || !Plan.isRound(sweep)) {
            return Optional.empty();
        }
        long budget = roundBudget();
        Cut cut = cut(backlog, budget);
        if (cut.parts.isEmpty()) {
            return Optional.empty();
        }
        List<Mark> all = marks.apply(cut.parts);
        for (int attempt = 0; attempt < ATTEMPTS && !cut.parts.isEmpty(); attempt++) {
            Set<String> names = cut.parts.stream().map(Part::name).collect(Collectors.toSet());
            List<Mark> ofCut =
                    all.stream().filter(m -> names.contains(m.part())).collect(Collectors.toList());
            List<Plan> plans =
                    planner.plan(
                            backlog.partition(),
                            sweep,
                            cut.closedSet,
                            keyColumns,
                            ofCut,
                            cut.fingerprints());
            if (plans.size() == 1 && plans.get(0).units().size() <= Plan.MAX_ROUND_UNITS) {
                return Optional.of(plans.get(0));
            }
            budget /= 2;
            cut = cut(backlog, budget);
        }
        return Optional.empty();
    }

    // the backlog's parts in block order, each whole, while their rows fit the budget and the
    // closed set the range cap; a part larger than the budget is left to the slots
    static Cut cut(Backlog backlog, long budget) {
        List<Part> parts = new ArrayList<>();
        IntervalSet closedSet = IntervalSet.empty();
        long rows = 0;
        for (Backlog.PartBacklog part : backlog.parts()) {
            if (rows + part.part.rows() > budget) {
                continue;
            }
            IntervalSet with = closedSet.union(part.blockSet());
            if (with.rangeCount() > ReadUnit.MAX_CLOSED_SET_RANGES) {
                break;
            }
            closedSet = with;
            parts.add(part.part);
            rows += part.part.rows();
        }
        return new Cut(parts, closedSet);
    }

    private long roundBudget() {
        return PLANNED_UNITS * tileRows;
    }

    static final class Cut {
        final List<Part> parts;
        final IntervalSet closedSet;

        Cut(List<Part> parts, IntervalSet closedSet) {
            this.parts = List.copyOf(parts);
            this.closedSet = closedSet;
        }

        Map<String, String> fingerprints() {
            Map<String, String> fingerprints = new TreeMap<>();
            parts.forEach(p -> fingerprints.put(p.name(), p.hashOfAllFiles()));
            return fingerprints;
        }
    }
}
