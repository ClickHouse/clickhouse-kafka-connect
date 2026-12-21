package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.client.api.ServerException;
import com.clickhouse.kafka.connect.source.connect.ConnectorParts;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * C20: the ClickHouse calls made at connector (and task) start are not retried, so a short outage
 * during start fails the connector, and Connect doesn't restart it.
 *
 * <p>Scenario: the connector starts while ClickHouse is briefly unreachable: the first read of the
 * table's metadata fails with {@code NETWORK_ERROR} (code 210, which {@code TransientErrors} counts
 * as temporary and the poll loop retries for {@code transient.retry.timeout.ms}); the next read
 * succeeds. {@code start()} must ride it out. Today the exception escapes {@code start()} at once,
 * because {@code ConnectorParts.of} reads the snapshot on the raw metadata and the client is built
 * with no retries.
 *
 * <p>Fails until C20 is fixed.
 */
class C20StartRetriesReproTest {

    private static final int NETWORK_ERROR = 210;
    private static final int HTTP_ERROR = 500;

    private final FakeMetadata table = new FakeMetadata();
    private final AtomicInteger snapshots = new AtomicInteger();
    private final MetadataSource flaky = new FailsOnce(table, snapshots);
    private final ClickHouseSourceConnector connector =
            new ClickHouseSourceConnector(
                    (config, offsets) -> ConnectorParts.of(config, flaky, offsets, () -> {}));

    C20StartRetriesReproTest() {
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
                                Map<Map<String, T>, Map<String, Object>> found = new HashMap<>();
                                partitions.forEach(key -> found.put(key, null));
                                return found;
                            }
                        };
                    }

                    @Override
                    public void requestTaskReconfiguration() {}

                    @Override
                    public void raiseError(Exception e) {}
                });
    }

    @AfterEach
    void stopConnector() {
        connector.stop();
    }

    @Test
    void aTemporaryClickHouseErrorAtConnectorStartIsRetried() {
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
        props.put("transient.retry.timeout.ms", "30000");
        try {
            connector.start(props);
        } catch (RuntimeException e) {
            fail(
                    "C20: a temporary ClickHouse error (code "
                            + NETWORK_ERROR
                            + ") on the first metadata read failed connector start() after "
                            + snapshots.get()
                            + " attempt(s) instead of being retried within"
                            + " transient.retry.timeout.ms: "
                            + e,
                    e);
        }
    }

    // the first snapshot fails as an unreachable server does; every later read answers
    private static final class FailsOnce implements MetadataSource {
        private final MetadataSource table;
        private final AtomicInteger snapshots;

        FailsOnce(MetadataSource table, AtomicInteger snapshots) {
            this.table = table;
            this.snapshots = snapshots;
        }

        @Override
        public TableSnapshot snapshot() {
            if (snapshots.incrementAndGet() == 1) {
                throw new ServerException(
                        NETWORK_ERROR, "Code: 210. NETWORK_ERROR", HTTP_ERROR, "q1");
            }
            return table.snapshot();
        }

        @Override
        public TableSnapshot eligibility() {
            return table.eligibility();
        }

        @Override
        public List<Part> activeParts() {
            return table.activeParts();
        }

        @Override
        public long rowsInBlock(String partition, long block) {
            return table.rowsInBlock(partition, block);
        }

        @Override
        public List<List<String>> sortKey() {
            return table.sortKey();
        }

        @Override
        public List<Mark> marks(Collection<Part> parts, int keyColumns) {
            return table.marks(parts, keyColumns);
        }
    }
}
