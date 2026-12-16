package com.clickhouse.kafka.connect.source;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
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
        connector.start(safeProps());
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

    @Test
    void validateReportsRefusalsUnderTheirKeys() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("exactly.once.support", "required");
        props.put("transaction.boundary", "connector");
        props.put("errors.retry.timeout", "-1");
        props.put("errors.tolerance", "all");

        Config config = connector.validate(props);

        ConfigValue tolerance =
                config.configValues().stream()
                        .filter(v -> v.name().equals("errors.tolerance"))
                        .findFirst()
                        .orElseThrow();
        assertEquals(
                List.of("errors.tolerance=all can drop records silently and is not allowed"),
                tolerance.errorMessages());
    }

    private static Map<String, String> safeProps() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("exactly.once.support", "required");
        props.put("transaction.boundary", "connector");
        props.put("errors.retry.timeout", "-1");
        return props;
    }

    private static ConfigValue valueNamed(Config config, String name) {
        return config.configValues().stream()
                .filter(v -> v.name().equals(name))
                .findFirst()
                .orElseThrow();
    }

    @Test
    void validateReportsMissingUrlAsAnError() {
        Config config = connector.validate(Map.of());

        List<String> errors = valueNamed(config, "clickhouse.url").errorMessages();
        assertTrue(errors.toString().contains("Missing required configuration"), errors.toString());
    }

    @Test
    void validateReportsANullVersionAsAnError() {
        Map<String, String> props = safeProps();
        props.put("fail.on.attach.below.version", null);

        Config config = connector.validate(props);

        assertTrue(!valueNamed(config, "fail.on.attach.below.version").errorMessages().isEmpty());
    }

    @Test
    void refusalKeepsTheConfiguredValue() {
        Map<String, String> props = safeProps();
        props.put("errors.tolerance", "all");

        assertEquals("all", valueNamed(connector.validate(props), "errors.tolerance").value());
    }

    @Test
    void startRefusesUnsafeSettings() {
        Map<String, String> props = safeProps();
        props.put("errors.tolerance", "all");

        ConnectException e = assertThrows(ConnectException.class, () -> connector.start(props));
        assertTrue(e.getMessage().contains("errors.tolerance=all"), e.getMessage());
    }

    @Test
    void startAcceptsSafeSettings() {
        connector.start(safeProps());
    }

    @Test
    void declaresExactlyOnceSupport() {
        assertEquals(ExactlyOnceSupport.SUPPORTED, connector.exactlyOnceSupport(safeProps()));
    }

    @Test
    void definesBoundariesOnlyWithConnectorBoundary() {
        Map<String, String> props = safeProps();
        props.put("transaction.boundary", " Connector ");
        assertEquals(
                ConnectorTransactionBoundaries.SUPPORTED,
                connector.canDefineTransactionBoundaries(props));
        props.put("transaction.boundary", "poll");
        assertEquals(
                ConnectorTransactionBoundaries.UNSUPPORTED,
                connector.canDefineTransactionBoundaries(props));
        props.remove("transaction.boundary");
        assertEquals(
                ConnectorTransactionBoundaries.UNSUPPORTED,
                connector.canDefineTransactionBoundaries(props));
    }
}
