package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.kafka.connect.source.clickhouse.ReadRetries;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class RetriedMetadataTest {

    private final FakeMetadata fake = new FakeMetadata();
    private RuntimeException failure;
    private int failuresLeft;
    private int calls;

    // fails the next calls of any method with `failure`, then answers as the fake does
    private final MetadataSource flaky =
            new MetadataSource() {
                @Override
                public TableSnapshot snapshot() {
                    return call(fake::snapshot);
                }

                @Override
                public TableSnapshot eligibility() {
                    return call(fake::eligibility);
                }

                @Override
                public List<Part> activeParts() {
                    return call(fake::activeParts);
                }

                @Override
                public long rowsInBlock(String partition, long block) {
                    return call(() -> fake.rowsInBlock(partition, block));
                }

                @Override
                public List<List<String>> sortKey() {
                    return call(fake::sortKey);
                }

                @Override
                public List<Mark> marks(Collection<Part> parts, int keyColumns) {
                    return call(() -> fake.marks(parts, keyColumns));
                }
            };

    private <T> T call(Supplier<T> answer) {
        calls++;
        if (failuresLeft > 0) {
            failuresLeft--;
            throw failure;
        }
        return answer.get();
    }

    private MetadataSource retried() {
        return RetriedMetadata.of(
                flaky, ReadRetries.executor(60_000, SourceConnectorException.class));
    }

    private void failNext(int times, RuntimeException with) {
        failuresLeft = times;
        failure = with;
    }

    @Test
    void aPartListThatFailsWhileClickHouseRestartsIsReadAgain() {
        fake.parts.add(new Part("all_1_1_0", "all", 1, 1, 0, 10, "h"));
        failNext(2, new ConnectionInitiationException("clickhouse:8123 failed to respond"));
        assertEquals(fake.parts, retried().activeParts());
        assertEquals(3, calls);
    }

    @Test
    void everyReadIsRetriedTheSameWay() {
        MetadataSource metadata = retried();
        failNext(1, new ConnectionInitiationException("down"));
        metadata.marks(List.of(), 1);
        failNext(1, new ConnectionInitiationException("down"));
        metadata.rowsInBlock("all", 1);
        failNext(1, new ConnectionInitiationException("down"));
        metadata.sortKey();
        failNext(1, new ConnectionInitiationException("down"));
        metadata.eligibility();
        failNext(1, new ConnectionInitiationException("down"));
        metadata.snapshot();
        assertEquals(10, calls);
    }

    @Test
    void aStopIsThrownAtOnce() {
        IneligibleTableException stop = new IneligibleTableException("gone");
        failNext(1, stop);
        assertSame(stop, assertThrows(IneligibleTableException.class, retried()::activeParts));
        assertEquals(1, calls);
    }

    @Test
    void aFailureThatIsNotTemporaryIsThrownAtOnce() {
        IllegalStateException bug = new IllegalStateException("not a network failure");
        failNext(1, bug);
        assertSame(bug, assertThrows(IllegalStateException.class, retried()::sortKey));
        assertEquals(1, calls);
    }
}
