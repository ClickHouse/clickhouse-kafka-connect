package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class ReadUnitKindsTest {

    @Test
    void everyReadUnitKindHasADescription() {
        for (ReadUnit.Kind kind : ReadUnit.Kind.values()) {
            ReadUnit unit =
                    kind == ReadUnit.Kind.TILE
                            ? ReadUnit.tile(
                                    "all", IntervalSet.of(1), List.of(), KeyRange.all(), null)
                            : ReadUnit.freshPart("all", "all_1_1_0", 1);
            assertEquals(
                    kind, unit.kind(), "a new kind needs a case here and in every switch on it");
            unit.toString();
        }
    }
}
