package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** The task's policies, one per kind it reads. */
public final class UnitPolicies {

    private final Map<UnitKind, UnitPolicy> byKind;
    private final List<UnitPolicy> byPriority;

    private UnitPolicies(Map<UnitKind, UnitPolicy> byKind) {
        this.byKind = byKind;
        List<UnitPolicy> ordered = new ArrayList<>(byKind.values());
        // EnumMap values come in kind order, and the sort is stable
        ordered.sort(Comparator.comparingInt(UnitPolicy::priority));
        this.byPriority = List.copyOf(ordered);
    }

    /**
     * A task's policies: its tiles not yet delivered (the snapshot's, then the catch-up rounds',
     * read from the parts that hold them) and, with {@code slots}, the new blocks of its slots,
     * fresh first, huge ones in key slices with the tiles, and merged-away last.
     *
     * @param activeParts the table's active parts, which a round's tiles are read from
     * @param awaitsCarrier whether a plan's sweep still needs a unit to carry its entries: its
     *     tiles are then handed out one at a time
     */
    public static UnitPolicies forTask(
            List<UnitRef> pendingTiles,
            Supplier<List<Part>> activeParts,
            Optional<SlotSources> slots,
            Predicate<Plan> awaitsCarrier) {
        List<UnitRef> snapshot = new ArrayList<>();
        List<UnitRef> rounds = new ArrayList<>();
        for (UnitRef tile : pendingTiles) {
            (Plan.isRound(tile.plan().sweep()) ? rounds : snapshot).add(tile);
        }
        List<UnitPolicy> policies =
                new ArrayList<>(
                        List.of(
                                new SnapshotTilePolicy(snapshot, awaitsCarrier),
                                new CatchUpTilePolicy(rounds, activeParts, awaitsCarrier)));
        slots.ifPresent(
                sources -> {
                    SlotScanner scanner = new SlotScanner(sources);
                    policies.add(new SlotPolicy(UnitKind.INCREMENTAL_FRESH, scanner));
                    policies.add(new SlotPolicy(UnitKind.INCREMENTAL_MERGED_AWAY, scanner));
                    policies.add(new SlicePolicy(scanner));
                });
        return of(policies);
    }

    /**
     * @throws IllegalArgumentException if two policies are for the same kind
     */
    public static UnitPolicies of(Collection<? extends UnitPolicy> policies) {
        Map<UnitKind, UnitPolicy> byKind = new EnumMap<>(UnitKind.class);
        for (UnitPolicy policy : policies) {
            if (byKind.putIfAbsent(policy.kind(), policy) != null) {
                throw new IllegalArgumentException("two policies for " + policy.kind());
            }
        }
        return new UnitPolicies(byKind);
    }

    /**
     * @throws IllegalStateException if the task has no policy for {@code kind}
     */
    public UnitPolicy of(UnitKind kind) {
        UnitPolicy policy = byKind.get(kind);
        if (policy == null) {
            throw new IllegalStateException("this task reads no " + kind + " units");
        }
        return policy;
    }

    /** The order {@code poll()} looks for work in. */
    public List<UnitPolicy> byPriority() {
        return byPriority;
    }
}
