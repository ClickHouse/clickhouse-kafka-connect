package com.clickhouse.kafka.connect.source;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.connect.ConnectorParts;
import com.clickhouse.kafka.connect.source.connect.TaskConfigs;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;

class ClickHouseSourceConnectorTest {

    private final FakeMetadata metadata = new FakeMetadata();
    private final ClickHouseSourceConnector connector =
            new ClickHouseSourceConnector(
                    (config, offsets) -> ConnectorParts.of(config, metadata, offsets, () -> {}));

    ClickHouseSourceConnectorTest() {
        connector.initialize(
                new SourceConnectorContext() {
                    @Override
                    public OffsetStorageReader offsetStorageReader() {
                        return new OffsetStorageReader() {
                            @Override
                            public <T> Map<String, Object> offset(Map<String, T> partition) {
                                return null;
                            }

                            @Override
                            public <T> Map<Map<String, T>, Map<String, Object>> offsets(
                                    Collection<Map<String, T>> partitions) {
                                return Map.of();
                            }
                        };
                    }

                    @Override
                    public void requestTaskReconfiguration() {}

                    @Override
                    public void raiseError(Exception e) {}
                });
    }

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
    void eachTaskGetsItsTilesAndTheSettings() {
        metadata.parts.add(new Part("all_1_2_1", "all", 1, 2, 1, 3_000, "h"));
        for (long k = 0; k < 30; k++) {
            metadata.marks.add(new Mark("all_1_2_1", 100, Optional.of(List.of(Long.toString(k)))));
        }
        connector.start(safeProps());
        List<Map<String, String>> configs = connector.taskConfigs(2);
        assertEquals(2, configs.size());
        int units = 0;
        for (Map<String, String> config : configs) {
            assertEquals("orders", config.get("clickhouse.table"));
            units += TaskConfigs.decode(config).units().size();
        }
        // 3,000 rows at W = 1,000: tiles of at most 900 rows
        assertEquals(4, units);
    }

    @Test
    void anEmptyTableInSnapshotModeStartsOneIdleTask() {
        Map<String, String> props = safeProps();
        props.put("mode", "snapshot");
        connector.start(props);
        List<Map<String, String>> configs = connector.taskConfigs(4);
        assertEquals(1, configs.size());
        assertEquals(List.of(), TaskConfigs.decode(configs.get(0)).units());
    }

    @Test
    void anEmptyTableStillGetsTasksForItsSlots() {
        connector.start(safeProps());
        List<Map<String, String>> configs = connector.taskConfigs(4);
        assertEquals(4, configs.size());
        assertEquals(List.of(1, 5, 9, 13), TaskConfigs.decode(configs.get(1)).slots());
    }

    @Test
    void startRefusesAnIneligibleTable() {
        metadata.settings.clear();
        assertThrows(IneligibleTableException.class, () -> connector.start(safeProps()));
    }

    @Test
    void alterOffsetsRefusesAnUnreadableValue() {
        Map<String, Object> key = OffsetKeys.unit("shop.orders", "all", 0, 0, 0);
        Map<String, Object> value = Map.of("v", 1L, "s", "done");
        assertThrows(
                ConnectException.class,
                () -> connector.alterOffsets(safeProps(), Map.of(key, value)));
    }

    @Test
    void alterOffsetsAcceptsAReset() {
        Map<Map<String, ?>, Map<String, ?>> reset = new HashMap<>();
        reset.put(OffsetKeys.unit("shop.orders", "all", 0, 0, 0), null);
        assertTrue(connector.alterOffsets(safeProps(), reset));
    }

    @Test
    void alterOffsetsRefusesAnotherTablesOffsets() {
        Map<Map<String, ?>, Map<String, ?>> reset = new HashMap<>();
        reset.put(OffsetKeys.unit("shop.other", "all", 0, 0, 0), null);
        assertThrows(ConnectException.class, () -> connector.alterOffsets(safeProps(), reset));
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
        props.put("max.rows.per.transaction", "1000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        props.put("value.converter.schemas.enable", "true");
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
    void startRefusesWithoutItsOwnValueConverter() {
        Map<String, String> props = safeProps();
        props.remove("value.converter");

        ConnectException e = assertThrows(ConnectException.class, () -> connector.start(props));
        assertTrue(e.getMessage().contains("set value.converter on the connector"), e.getMessage());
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
