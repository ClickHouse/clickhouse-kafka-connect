package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RowIdTest {

    @Test
    void rowIdParsesItsOwnFormat() {
        RowId id = RowId.of("202611", 7, 42);
        assertEquals("202611:7:42", id.toString());
        assertEquals(id, RowId.parse("202611:7:42"));
        assertEquals(7, id.block());
        assertEquals(42, id.offset());
    }

    @Test
    void rowIdSplitsOnTheLastTwoColons() {
        RowId id = RowId.parse("a:b:3:4");
        assertEquals("a:b", id.partition());
        assertEquals(3, id.block());
    }

    @ParameterizedTest
    @ValueSource(strings = {"202611:7", ":7:42", "202611:x:42", "202611:7:-1", "202611:-7:1"})
    void rejectsMalformedIds(String text) {
        assertThrows(IllegalArgumentException.class, () -> RowId.parse(text));
    }
}
