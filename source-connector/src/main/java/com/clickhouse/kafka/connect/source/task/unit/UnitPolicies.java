package com.clickhouse.kafka.connect.source.task.unit;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * The task's policies, one per kind it reads: the tiles' from {@code TilePolicies}, the slots' from
 * {@code SlotPolicies}.
 */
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
    UnitPolicy of(UnitKind kind) {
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
