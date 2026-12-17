package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

public class ReadUnitKindsTest {

    @Test
    void everyReadUnitKindHasADescription() {
        for (ReadUnit.Kind kind : ReadUnit.Kind.values()) {
            ReadUnit unit = unitOf(kind, "all");
            assertEquals(
                    kind, unit.kind(), "a new kind needs a case here and in every switch on it");
            unit.toString();
        }
    }

    /** One unit of each kind; a new kind needs a case here. */
    public static ReadUnit unitOf(ReadUnit.Kind kind, String partition) {
        switch (kind) {
            case TILE:
                return ReadUnit.tile(partition, IntervalSet.of(1), List.of(), KeyRange.all(), null);
            case HINTED_TILE:
                return ReadUnit.hintedTile(
                        partition,
                        IntervalSet.of(1),
                        List.of(),
                        KeyRange.all(),
                        null,
                        List.of(partition + "_1_1_0"));
            case FRESH_PART:
                return ReadUnit.freshPart(partition, partition + "_1_1_0", 1);
            case HOLDING_PART:
                return ReadUnit.mergedAway(partition, partition + "_1_3_1", IntervalSet.of(2));
            case KEY_SLICE:
                return ReadUnit.keySlice(
                        partition, partition + "_1_3_1", 2, List.of(), KeyRange.all(), null);
            default:
                throw new IllegalStateException("no example of " + kind);
        }
    }
}
