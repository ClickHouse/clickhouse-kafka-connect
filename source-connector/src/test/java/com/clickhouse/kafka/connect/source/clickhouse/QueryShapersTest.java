package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class QueryShapersTest {

    @Test
    void columnReadsHaveStableIds() {
        assertEquals(
                List.of("read.map-as-entries", "read.text-valid-utf8"),
                QueryShapers.ALL.stream().map(QueryShaper::id).collect(Collectors.toList()));
    }
}
