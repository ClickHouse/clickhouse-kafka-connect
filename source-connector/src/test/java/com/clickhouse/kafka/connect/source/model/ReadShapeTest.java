package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class ReadShapeTest {

    @Test
    void keepsOnlySelectedColumnsInTableOrder() {
        ReadShape shape =
                ReadShape.of(
                        List.of(
                                new Column("b", "UInt8", "", "", true),
                                new Column("m", "UInt8", "MATERIALIZED", "1", false),
                                new Column("a", "String", "DEFAULT", "''", false),
                                new Column("x", "String", "ALIAS", "b", false),
                                new Column("e", "String", "EPHEMERAL", "''", false)));
        assertEquals(List.of("b", "a"), shape.names());
        assertEquals(2, shape.size());
        assertEquals("UInt8", shape.columns().get(0).type());
    }
}
