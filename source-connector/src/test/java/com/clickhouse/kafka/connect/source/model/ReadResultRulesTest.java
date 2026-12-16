package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ReadResultRulesTest {

    @Test
    void rowRulesRunInOrderWithStableIds() {
        assertEquals(
                List.of(
                        "row.in-partition",
                        "row.inside-part-range",
                        "row.block-required",
                        "row.unique"),
                ReadResultRules.ROW.stream()
                        .map(ReadResultRules.RowRule::id)
                        .collect(Collectors.toList()));
    }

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
