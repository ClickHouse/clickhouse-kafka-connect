package com.clickhouse.kafka.connect.source.task.unit;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class CatchUpTilePolicyTest {

    private final List<Part> parts = new ArrayList<>();

    private static Part part(String partition, long min, long max, int level) {
        String name = partition + "_" + min + "_" + max + "_" + level;
        return new Part(name, partition, min, max, level, 100, "h" + name);
    }

    private static final Plan ROUND =
            Plan.of(
                    "p",
                    2,
                    0,
                    IntervalSet.parse("10-19,30"),
                    List.of(List.of("id", "UInt64")),
                    List.of(PlanUnit.tile(0, KeyRange.all(), 100)),
                    Map.of());

    @Test
    void aRoundTileNamesOnlyThePartsHoldingItsClosedSetAsTheyAreNow() {
        parts.addAll(
                List.of(
                        part("p", 1, 9, 1),
                        part("p", 10, 15, 1),
                        part("p", 16, 25, 1),
                        part("p", 26, 29, 1),
                        part("p", 30, 30, 0),
                        part("q", 10, 19, 1)));
        CatchUpTilePolicy policy =
                new CatchUpTilePolicy(
                        List.of(new UnitRef(ROUND, 0)), () -> List.copyOf(parts), plan -> false);
        WorkItem item = policy.next().orElseThrow();
        // what a reader thread reads at each attempt
        Supplier<ReadUnit> attempts = policy.readUnits(item);
        ReadUnit unit = attempts.get();
        assertEquals(ReadUnit.Kind.HINTED_TILE, unit.kind());
        assertEquals(IntervalSet.parse("10-19,30"), unit.requiredBlocks());
        assertEquals(List.of("p_10_15_1", "p_16_25_1", "p_30_30_0"), unit.hintedParts());
        // a merge since: the next attempt names the part that holds the blocks now
        parts.removeIf(p -> p.partitionId().equals("p") && p.minBlock() >= 10);
        parts.add(part("p", 10, 30, 2));
        assertEquals(List.of("p_10_30_2"), attempts.get().hintedParts());
    }

    @Test
    void theSnapshotsTilesAndTheRoundsGoToTheirOwnPolicies() {
        Plan snapshot =
                Plan.of(
                        "p",
                        Plan.SNAPSHOT_SWEEP,
                        0,
                        IntervalSet.parse("1-9"),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 100)),
                        Map.of());
        UnitPolicies policies =
                UnitPolicies.forTask(
                        List.of(new UnitRef(ROUND, 0), new UnitRef(snapshot, 0)),
                        List::of,
                        Optional.empty(),
                        plan -> false);
        assertEquals(
                ReadUnit.Kind.TILE,
                policies.of(UnitKind.SNAPSHOT_TILE)
                        .readUnit(policies.of(UnitKind.SNAPSHOT_TILE).next().orElseThrow())
                        .kind());
        assertEquals(
                ReadUnit.Kind.HINTED_TILE,
                policies.of(UnitKind.CATCH_UP_TILE)
                        .readUnit(policies.of(UnitKind.CATCH_UP_TILE).next().orElseThrow())
                        .kind());
    }
}
