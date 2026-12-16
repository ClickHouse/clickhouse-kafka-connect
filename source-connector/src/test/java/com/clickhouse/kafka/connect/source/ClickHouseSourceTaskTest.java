package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import java.util.Map;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;

class ClickHouseSourceTaskTest {

    @Test
    void missingTransactionContextRefusesToStart() {
        ClickHouseSourceTask task = new ClickHouseSourceTask();
        task.initialize(
                new SourceTaskContext() {
                    @Override
                    public Map<String, String> configs() {
                        return Map.of();
                    }

                    @Override
                    public OffsetStorageReader offsetStorageReader() {
                        return null;
                    }
                });
        IneligibleTableException e =
                assertThrows(
                        IneligibleTableException.class,
                        () ->
                                task.start(
                                        Map.of(
                                                "clickhouse.url", "http://localhost:1",
                                                "clickhouse.database", "shop",
                                                "clickhouse.table", "orders")));
        assertTrue(e.getMessage().contains("exactly.once.source.support"), e.getMessage());
    }
}
