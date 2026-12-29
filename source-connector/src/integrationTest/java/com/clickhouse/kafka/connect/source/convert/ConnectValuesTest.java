package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Test;

class ConnectValuesTest {

    private static final Schema UUID = SchemaBuilder.string().name("io.debezium.data.Uuid").build();

    @Test
    void aValueIsComparedEvenWhenItsLabelIsLost() {
        ConnectValues.Comparison c = ConnectValues.compare(UUID, "a", Schema.STRING_SCHEMA, "b");
        assertTrue(c.value().orElse("").contains("expected String a"), c.value().toString());
        assertTrue(
                c.label().orElse("").contains("name io.debezium.data.Uuid"), c.label().toString());
    }

    @Test
    void aLostLabelAloneIsNoValueDifference() {
        ConnectValues.Comparison c = ConnectValues.compare(UUID, "a", Schema.STRING_SCHEMA, "a");
        assertEquals(Optional.empty(), c.value());
        assertTrue(c.label().isPresent());
    }
}
