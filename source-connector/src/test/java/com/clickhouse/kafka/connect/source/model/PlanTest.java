package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PlanTest {

    private static Plan plan(int sweep, int index, int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(PlanUnit.tile(i, KeyRange.all(), 1));
        }
        return Plan.of(
                "all",
                sweep,
                index,
                IntervalSet.of(1),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    @Test
    void aRoundIsOnePlanOfAtMost255Units() {
        assertEquals(255, plan(1, 0, 255).units().size());
        assertThrows(IllegalArgumentException.class, () -> plan(1, 0, 256));
        assertThrows(IllegalArgumentException.class, () -> plan(5, 1, 1));
        assertEquals(2048, plan(0, 3, 2048).units().size());
    }

    @Test
    void sweepsStopAtRound63() {
        assertEquals(63, plan(63, 0, 1).sweep());
        assertThrows(IllegalArgumentException.class, () -> plan(64, 0, 1));
    }

    @Test
    void readersProbeOnePlanOf256UnitKeysPerRound() {
        assertEquals(1, Plan.plansToProbe(1));
        assertEquals(256, Plan.unitsToProbe(63));
        assertEquals(Plan.MAX_PLANS_PER_SWEEP, Plan.plansToProbe(Plan.SNAPSHOT_SWEEP));
        assertEquals(Plan.MAX_UNITS, Plan.unitsToProbe(Plan.SNAPSHOT_SWEEP));
    }
}
