package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ColumnReadsTest {

    @Test
    void columnReadsHaveStableIds() {
        assertEquals(
                List.of("read.map-as-entries", "read.text-valid-utf8"),
                ColumnReads.ALL.stream()
                        .map(ColumnReads.ColumnRead::id)
                        .collect(Collectors.toList()));
    }
}
