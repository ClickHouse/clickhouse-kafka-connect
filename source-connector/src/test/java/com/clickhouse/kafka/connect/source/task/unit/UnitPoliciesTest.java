package com.clickhouse.kafka.connect.source.task.unit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class UnitPoliciesTest {

    private static UnitPolicy policy(UnitKind kind) {
        return new UnitPolicy() {
            @Override
            public UnitKind kind() {
                return kind;
            }

            @Override
            public Optional<WorkItem> next() {
                return Optional.empty();
            }

            @Override
            public ReadUnit readUnit(WorkItem item) {
                return ReadUnit.freshPart("all", "all_1_1_0", 1);
            }

            @Override
            public Commit commit(WorkItem item, int rows) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void completed(WorkItem item) {}

            @Override
            public void release(WorkItem item) {}
        };
    }

    private static Map<UnitKind, UnitPolicy> every() {
        Map<UnitKind, UnitPolicy> all = new EnumMap<>(UnitKind.class);
        for (UnitKind kind : UnitKind.values()) {
            all.put(kind, policy(kind));
        }
        return all;
    }

    @Test
    void everyKindHasAPriorityAndACoverage() {
        Map<UnitKind, Integer> priorities = new EnumMap<>(UnitKind.class);
        Map<UnitKind, Coverage> coverages = new EnumMap<>(UnitKind.class);
        for (UnitKind kind : UnitKind.values()) {
            priorities.put(kind, kind.priority());
            coverages.put(kind, kind.coverage());
        }
        assertEquals(
                Map.of(
                        UnitKind.INCREMENTAL_FRESH, 1,
                        UnitKind.SNAPSHOT_TILE, 2,
                        UnitKind.CATCH_UP_TILE, 2,
                        UnitKind.INCREMENTAL_MERGED_AWAY, 3,
                        UnitKind.KEY_SLICE, 2),
                priorities);
        assertEquals(
                Map.of(
                        UnitKind.INCREMENTAL_FRESH, Coverage.OWN_PART,
                        UnitKind.SNAPSHOT_TILE, Coverage.MARKERS,
                        UnitKind.CATCH_UP_TILE, Coverage.MARKERS,
                        UnitKind.INCREMENTAL_MERGED_AWAY, Coverage.OWN_PART,
                        UnitKind.KEY_SLICE, Coverage.OWN_PART),
                coverages);
    }

    @Test
    void policiesComeInPriorityOrderThenKindOrder() {
        UnitPolicies policies = UnitPolicies.of(every().values());
        assertEquals(
                List.of(
                        UnitKind.INCREMENTAL_FRESH,
                        UnitKind.SNAPSHOT_TILE,
                        UnitKind.CATCH_UP_TILE,
                        UnitKind.KEY_SLICE,
                        UnitKind.INCREMENTAL_MERGED_AWAY),
                policies.byPriority().stream().map(UnitPolicy::kind).collect(Collectors.toList()));
        for (UnitKind kind : UnitKind.values()) {
            assertEquals(kind, policies.of(kind).kind());
        }
    }

    @Test
    void aKindHasOnePolicyAndAMissingOneIsRefused() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        UnitPolicies.of(
                                List.of(
                                        policy(UnitKind.SNAPSHOT_TILE),
                                        policy(UnitKind.SNAPSHOT_TILE))));
        UnitPolicies snapshot = UnitPolicies.of(List.of(policy(UnitKind.SNAPSHOT_TILE)));
        assertThrows(IllegalStateException.class, () -> snapshot.of(UnitKind.CATCH_UP_TILE));
    }
}
