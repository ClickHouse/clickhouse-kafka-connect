package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ClosedSetTest {

    private static Part part(String name, String partition, long min, long max, long rows) {
        return new Part(name, partition, min, max, 0, rows, "h-" + name);
    }

    @Test
    void eachPartitionClosesOverItsActivePartsBlocks() {
        List<ClosedSet> sets =
                ClosedSet.of(
                        List.of(
                                part("202611_70_70_0", "202611", 70, 70, 5),
                                part("202610_1_65_3", "202610", 1, 65, 100),
                                part("202610_67_131_2", "202610", 67, 131, 50)));
        assertEquals(
                List.of("202610", "202611"),
                sets.stream().map(ClosedSet::partition).collect(Collectors.toList()));
        ClosedSet first = sets.get(0);
        assertEquals(IntervalSet.parse("1-65,67-131"), first.blocks());
        assertEquals(150, first.rows());
        assertEquals(
                Map.of("202610_1_65_3", "h-202610_1_65_3", "202610_67_131_2", "h-202610_67_131_2"),
                first.fingerprints());
        assertEquals(2, first.parts().size());
    }

    @Test
    void noPartsNoClosedSets() {
        assertEquals(List.of(), ClosedSet.of(List.of()));
    }
}
