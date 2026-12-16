package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.metrics.SourceMetrics;
import java.lang.management.ManagementFactory;
import java.util.Map;
import java.util.Set;
import javax.management.ObjectName;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.source.TransactionContext;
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

    // the server can't be reached, so start fails after the metrics are registered
    @Test
    void aFailedStartLeavesNoMetricsBehind() throws Exception {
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

                    @Override
                    public TransactionContext transactionContext() {
                        return new TransactionContext() {
                            @Override
                            public void commitTransaction() {}

                            @Override
                            public void commitTransaction(SourceRecord record) {}

                            @Override
                            public void abortTransaction() {}

                            @Override
                            public void abortTransaction(SourceRecord record) {}
                        };
                    }
                });
        assertThrows(
                RuntimeException.class,
                () ->
                        task.start(
                                Map.of(
                                        "name", "unreachable-source",
                                        "task.id", "7",
                                        "clickhouse.url", "http://localhost:1",
                                        "clickhouse.database", "shop",
                                        "clickhouse.table", "orders")));
        Set<ObjectName> left =
                ManagementFactory.getPlatformMBeanServer()
                        .queryNames(
                                new ObjectName(
                                        SourceMetrics.DOMAIN + ":connector=unreachable-source,*"),
                                null);
        assertEquals(Set.of(), left);
        task.stop();
    }
}
