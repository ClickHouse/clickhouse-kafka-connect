package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class ClickHouseConnectionIT {

    @Test
    void connectsAndReadsTheServerVersion() {
        try (ClickHouseConnection connection = ClickHouseServer.connect()) {
            assertTrue(connection.serverVersion().startsWith("25.8"), connection.serverVersion());
        }
    }

    @Test
    void queriesTakeServerSideParameters() {
        try (ClickHouseConnection connection = ClickHouseServer.connect()) {
            String value =
                    connection
                            .query("SELECT {name:String} AS v", Map.of("name", "it's \"quoted\""))
                            .get(0)
                            .getString("v");
            assertEquals("it's \"quoted\"", value);
        }
    }
}
