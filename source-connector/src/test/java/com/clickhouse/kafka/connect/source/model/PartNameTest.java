package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class PartNameTest {

    @ParameterizedTest
    @CsvSource({
        "all_1_1_0, all, 1, 1",
        "202610_67_131_2, 202610, 67, 131",
        "all_1_5_1_7, all, 1, 5",
        "2026-10_3_9_1, 2026-10, 3, 9",
        "cbf2d1a8e6d4f0a1b2c3d4e5f6a7b8c9_0_0_0, cbf2d1a8e6d4f0a1b2c3d4e5f6a7b8c9, 0, 0"
    })
    void partsNameTheirPartitionAndBlockRange(String name, String partition, long min, long max) {
        PartName part = PartName.parse(name);
        assertEquals(partition, part.partition());
        assertEquals(min, part.minBlock());
        assertEquals(max, part.maxBlock());
        assertEquals(IntervalSet.range(min, max), part.blocks());
    }

    @ParameterizedTest
    @ValueSource(strings = {"all_1_1", "all_a_1_0", "all_5_3_0", "_1_1_0", "all_1_1_0_1_2"})
    void malformedNamesAreRefused(String name) {
        assertThrows(IllegalArgumentException.class, () -> PartName.parse(name));
    }
}
