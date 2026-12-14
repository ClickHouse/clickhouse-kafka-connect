package com.clickhouse.kafka.connect.source;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.kafka.connect.source.SourceConnector;
import org.junit.jupiter.api.Test;

class ClickHouseSourceConnectorTest {

    private final ClickHouseSourceConnector connector = new ClickHouseSourceConnector();

    @Test
    void versionComesFromTheVersionFile() throws IOException {
        assertEquals(Files.readString(Path.of("VERSION")).trim(), connector.version());
    }

    @Test
    void taskReportsTheSameVersion() {
        assertEquals(connector.version(), new ClickHouseSourceTask().version());
    }

    @Test
    void tasksAreClickHouseSourceTasks() {
        assertEquals(ClickHouseSourceTask.class, connector.taskClass());
    }

    @Test
    void startsNoTasksYet() {
        connector.start(Map.of());
        assertTrue(connector.taskConfigs(4).isEmpty());
    }

    @Test
    void serviceManifestListsTheConnector() throws IOException {
        String name = "META-INF/services/" + SourceConnector.class.getName();
        try (InputStream in = getClass().getClassLoader().getResourceAsStream(name)) {
            assertNotNull(in, name);
            assertEquals(
                    ClickHouseSourceConnector.class.getName(),
                    new String(in.readAllBytes(), UTF_8).trim());
        }
    }
}
