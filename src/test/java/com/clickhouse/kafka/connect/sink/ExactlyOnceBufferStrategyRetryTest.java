package com.clickhouse.kafka.connect.sink;

import com.clickhouse.kafka.connect.sink.data.Data;
import com.clickhouse.kafka.connect.sink.data.Record;
import com.clickhouse.kafka.connect.sink.data.SchemaType;
import com.clickhouse.kafka.connect.sink.db.DBWriter;
import com.clickhouse.kafka.connect.sink.dlq.ErrorReporter;
import com.clickhouse.kafka.connect.sink.processing.Processing;
import com.clickhouse.kafka.connect.sink.state.provider.InMemoryState;
import com.clickhouse.kafka.connect.util.QueryIdentifier;
import com.clickhouse.kafka.connect.util.jmx.SinkTaskStatistics;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/** Redelivery of a failed put() with exactly-once buffering (#895). */
public class ExactlyOnceBufferStrategyRetryTest {

    private static final String TOPIC = "eo_buffer_retry";
    private static final int BUFFER_COUNT = 500;
    private static final String INJECTED_INSERT_FAILURE = "injected insert failure";

    /** One flush() call. */
    private static final class Flush {
        private final int partition;
        private final List<Long> offsets;
        private final boolean failed;

        Flush(int partition, List<Long> offsets, boolean failed) {
            this.partition = partition;
            this.offsets = offsets;
            this.failed = failed;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Flush)) {
                return false;
            }
            Flush other = (Flush) o;
            return partition == other.partition && failed == other.failed && offsets.equals(other.offsets);
        }

        @Override
        public int hashCode() {
            return Objects.hash(partition, offsets, failed);
        }

        @Override
        public String toString() {
            return String.format("Flush{partition=%d, offsets=[%d..%d] (%d), failed=%b}", partition,
                    offsets.get(0), offsets.get(offsets.size() - 1), offsets.size(), failed);
        }
    }

    private final List<Flush> flushes = new ArrayList<>();
    private final Set<Integer> failingCalls = new HashSet<>();
    private final RetriableException injected = new RetriableException("injected flush failure");
    private SinkTaskStatistics statistics;

    @BeforeEach
    public void setUp() {
        statistics = new SinkTaskStatistics(0);
        statistics.registerMBean();
    }

    @AfterEach
    public void tearDown() {
        statistics.unregisterMBean();
    }

    // Buffer only: the flusher records chunks and fails the chosen calls.

    @Test
    public void firstChunkFailureDoesNotBufferTheBatchTwice() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 300));
        failingCalls.add(1);
        List<SinkRecord> batch = records(0, 300, 300);
        assertSame(injected, assertThrows(RetriableException.class, () -> strategy.put(batch)));

        strategy.put(batch); // redelivery
        strategy.put(records(0, 600, 400));

        assertEquals(List.of(
                new Flush(0, range(0, 500), true),
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), false)), flushes);
    }

    @Test
    public void laterChunkFailureResumesAtTheFailedChunk() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 300));
        failingCalls.add(2);
        List<SinkRecord> batch = records(0, 300, 1000);
        assertThrows(RetriableException.class, () -> strategy.put(batch));

        strategy.put(batch); // redelivery
        strategy.put(records(0, 1300, 200));

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(500, 500), false),
                new Flush(0, range(1000, 500), false)), flushes);
    }

    @Test
    public void failureInOnePartitionDoesNotReplayAnotherPartitionsFlushedChunk() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        List<SinkRecord> first = concat(records(0, 0, 300), records(1, 0, 300));
        strategy.put(first);

        failingCalls.add(2);
        List<SinkRecord> batch = concat(records(0, 300, 300), records(1, 300, 300));
        assertThrows(RetriableException.class, () -> strategy.put(batch));

        strategy.put(batch); // redelivery
        List<SinkRecord> next = concat(records(0, 600, 400), records(1, 600, 400));
        strategy.put(next);

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(1, range(0, 500), true),
                new Flush(1, range(0, 500), false),
                new Flush(0, range(500, 500), false),
                new Flush(1, range(500, 500), false)), flushes);
    }

    @Test
    public void failedRedeliveryStillSkipsTheChunksFlushedBeforeTheFirstFailure() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 300));
        failingCalls.add(2);
        failingCalls.add(3);
        List<SinkRecord> batch = records(0, 300, 1000);
        assertThrows(RetriableException.class, () -> strategy.put(batch));
        assertThrows(RetriableException.class, () -> strategy.put(batch)); // redelivery fails too

        strategy.put(batch); // second redelivery
        strategy.put(records(0, 1300, 200));

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(500, 500), false),
                new Flush(0, range(1000, 500), false)), flushes);
    }

    @Test
    public void restartedOffsetsWithoutAFailedPutAreNotSkipped() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 500));

        strategy.put(records(0, 0, 500)); // defensive: Connect resends lower offsets only after close()

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(0, 500), false)), flushes);
    }

    @Test
    public void successfulPutsKeepOnlyTheTailBuffered() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 1200));
        strategy.put(records(0, 1200, 100)); // tail 1000-1299 stays buffered
        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), false)), flushes);

        strategy.put(records(0, 1300, 200));

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), false),
                new Flush(0, range(1000, 500), false)), flushes);
    }

    @Test
    public void redeliverySkipsEveryChunkFlushedBeforeTheFailure() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        failingCalls.add(3);
        List<SinkRecord> batch = records(0, 0, 1500);
        assertThrows(RetriableException.class, () -> strategy.put(batch));

        strategy.put(batch); // redelivery

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), false),
                new Flush(0, range(1000, 500), true),
                new Flush(0, range(1000, 500), false)), flushes);
    }

    @Test
    public void redeliveryThatFlushesAndFailsAgainResumesAtTheNewFailedChunk() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        failingCalls.add(2);
        failingCalls.add(4);
        List<SinkRecord> batch = records(0, 0, 1500);
        assertThrows(RetriableException.class, () -> strategy.put(batch));
        assertThrows(RetriableException.class, () -> strategy.put(batch)); // redelivery flushes 500-999, then fails

        strategy.put(batch); // second redelivery

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(500, 500), false),
                new Flush(0, range(1000, 500), true),
                new Flush(0, range(1000, 500), false)), flushes);
    }

    @Test
    public void offsetsAreNotSkippedAfterTheRedeliverySucceeded() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(records(0, 0, 300));
        failingCalls.add(2);
        List<SinkRecord> batch = records(0, 300, 1000);
        assertThrows(RetriableException.class, () -> strategy.put(batch));
        strategy.put(batch); // redelivery

        strategy.put(records(0, 400, 200)); // defensive: Connect resends lower offsets only after close()

        List<Long> mixed = new ArrayList<>(range(1000, 300));
        mixed.addAll(range(400, 200));
        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(500, 500), false),
                new Flush(0, mixed, false)), flushes);
    }

    @Test
    public void partitionAfterTheFailingOneIsNotBufferedTwice() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        failingCalls.add(1); // partition 1 is never reached
        List<SinkRecord> batch = concat(records(0, 0, 500), records(1, 0, 500));
        assertThrows(RetriableException.class, () -> strategy.put(batch));

        strategy.put(batch); // redelivery

        assertEquals(List.of(
                new Flush(0, range(0, 500), true),
                new Flush(0, range(0, 500), false),
                new Flush(1, range(0, 500), false)), flushes);
    }

    @Test
    public void revokingAnotherPartitionKeepsTheSkippedOffsetsOfTheRemainingOne() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        strategy.put(concat(records(0, 0, 300), records(1, 0, 300)));
        failingCalls.add(2); // partition 0 flushes, partition 1 fails
        assertThrows(RetriableException.class,
                () -> strategy.put(concat(records(0, 300, 300), records(1, 300, 300))));
        strategy.close(List.of(new TopicPartition(TOPIC, 1)));

        strategy.put(records(0, 300, 300)); // redelivery without partition 1
        strategy.put(records(0, 600, 400));

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(1, range(0, 500), true),
                new Flush(0, range(500, 500), false)), flushes);
    }

    @Test
    public void revokedPartitionAcceptsItsOffsetsAgainAfterReassignment() {
        ExactlyOnceBufferStrategy strategy = recordingStrategy();
        failingCalls.add(2);
        assertThrows(RetriableException.class, () -> strategy.put(records(0, 0, 1000)));
        strategy.close(List.of(new TopicPartition(TOPIC, 0)));

        strategy.put(records(0, 0, 1000)); // reassigned: from the committed offset

        assertEquals(List.of(
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), true),
                new Flush(0, range(0, 500), false),
                new Flush(0, range(500, 500), false)), flushes);
    }

    // Real Processing with in-memory state. Offsets start at 1000 so the ZERO branch cannot hide a replay.

    @Test
    public void stateMachineLaterChunkFailureIsRetriedWithoutFailingTheTask() {
        FailingWriter writer = new FailingWriter(2);
        ExactlyOnceBufferStrategy strategy = processingStrategy(writer);
        strategy.put(records(0, 1000, 300));
        List<SinkRecord> batch = records(0, 1300, 1000);
        assertInjectedInsertFailure(() -> strategy.put(batch));

        strategy.put(batch); // redelivery
        strategy.put(records(0, 2300, 200));

        assertEquals(writtenOnce(0, 1000, 1500), writer.writes);
    }

    @Test
    public void stateMachineFailureInOnePartitionDoesNotReplayAnotherPartition() {
        FailingWriter writer = new FailingWriter(3); // partition 1's chunk fails
        ExactlyOnceBufferStrategy strategy = processingStrategy(writer);
        List<SinkRecord> first = concat(records(0, 1000, 300), records(1, 1000, 300));
        strategy.put(first);

        List<SinkRecord> batch = concat(records(0, 1300, 1000), records(1, 1300, 300));
        assertInjectedInsertFailure(() -> strategy.put(batch));

        strategy.put(batch); // redelivery
        List<SinkRecord> next = concat(records(0, 2300, 200), records(1, 1600, 400));
        strategy.put(next);

        Map<String, Integer> expected = new HashMap<>(writtenOnce(0, 1000, 1500));
        expected.putAll(writtenOnce(1, 1000, 1000));
        assertEquals(expected, writer.writes);
    }

    @Test
    public void stateMachineFirstChunkFailureIsRetriedWithoutFailingTheTask() {
        FailingWriter writer = new FailingWriter(1);
        ExactlyOnceBufferStrategy strategy = processingStrategy(writer);
        strategy.put(records(0, 1000, 300));
        List<SinkRecord> batch = records(0, 1300, 300);
        assertInjectedInsertFailure(() -> strategy.put(batch));

        strategy.put(batch); // redelivery
        strategy.put(records(0, 1600, 400));

        assertEquals(writtenOnce(0, 1000, 1000), writer.writes);
    }

    /** Fails the Nth doInsert and counts writes per offset (InMemoryDBWriter cannot count duplicates). */
    private static final class FailingWriter implements DBWriter {
        private final int failingCall;
        private final Map<String, Integer> writes = new HashMap<>();
        private int calls;

        FailingWriter(int failingCall) {
            this.failingCall = failingCall;
        }

        @Override
        public boolean start(ClickHouseSinkConfig csc) {
            return true;
        }

        @Override
        public void stop() {
        }

        @Override
        public void doInsert(List<Record> records, QueryIdentifier queryId) {
            if (++calls == failingCall) {
                throw new RetriableException(INJECTED_INSERT_FAILURE);
            }
            for (Record record : records) {
                writes.merge(key(record.getRecordOffsetContainer().getPartition(),
                        record.getRecordOffsetContainer().getOffset()), 1, Integer::sum);
            }
        }

        @Override
        public void doInsert(List<Record> records, QueryIdentifier queryId, ErrorReporter errorReporter) {
            doInsert(records, queryId);
        }

        @Override
        public long recordsInserted() {
            return writes.size();
        }
    }

    private ExactlyOnceBufferStrategy recordingStrategy() {
        ChunkFlusher flusher = mock(ChunkFlusher.class);
        doAnswer(invocation -> {
            List<SinkRecord> chunk = invocation.getArgument(0);
            boolean fail = failingCalls.contains(flushes.size() + 1);
            flushes.add(new Flush(chunk.get(0).kafkaPartition(),
                    chunk.stream().map(SinkRecord::kafkaOffset).collect(Collectors.toList()), fail));
            if (fail) {
                throw injected;
            }
            return null;
        }).when(flusher).flush(anyList());
        return new ExactlyOnceBufferStrategy(flusher, BUFFER_COUNT);
    }

    private ExactlyOnceBufferStrategy processingStrategy(DBWriter writer) {
        Processing processing = new Processing(new InMemoryState(), writer, null,
                new ClickHouseSinkConfig(new HashMap<>()), statistics);
        ChunkFlusher flusher = mock(ChunkFlusher.class);
        doAnswer(invocation -> {
            List<SinkRecord> chunk = invocation.getArgument(0);
            List<Record> converted = chunk.stream()
                    .map(ExactlyOnceBufferStrategyRetryTest::toRecord)
                    .collect(Collectors.toList());
            processing.doLogic(converted);
            return null;
        }).when(flusher).flush(anyList());
        return new ExactlyOnceBufferStrategy(flusher, BUFFER_COUNT);
    }

    private static Record toRecord(SinkRecord sr) {
        return Record.newRecord(SchemaType.SCHEMA, sr.topic(), sr.kafkaPartition(), sr.kafkaOffset(), null,
                Collections.singletonMap("off", new Data(Schema.INT64_SCHEMA, sr.kafkaOffset())), "default", sr);
    }

    private static List<SinkRecord> records(int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>(count);
        for (long offset = startOffset; offset < startOffset + count; offset++) {
            records.add(new SinkRecord(TOPIC, partition, null, null, null, "value-" + offset, offset,
                    System.currentTimeMillis(), TimestampType.CREATE_TIME));
        }
        return records;
    }

    /** Processing wraps the insert failure; Utils.handleException is bypassed here. */
    private static void assertInjectedInsertFailure(Executable put) {
        RuntimeException e = assertThrows(RuntimeException.class, put);
        assertTrue(e.getCause() instanceof RetriableException, () -> "unexpected failure: " + e);
        assertEquals(INJECTED_INSERT_FAILURE, e.getCause().getMessage());
    }

    @SafeVarargs
    private static List<SinkRecord> concat(List<SinkRecord>... batches) {
        List<SinkRecord> all = new ArrayList<>();
        for (List<SinkRecord> batch : batches) {
            all.addAll(batch);
        }
        return all;
    }

    private static List<Long> range(long start, int count) {
        return LongStream.range(start, start + count).boxed().collect(Collectors.toList());
    }

    /** Each offset in [start, start + count) written once. */
    private static Map<String, Integer> writtenOnce(int partition, long start, int count) {
        Map<String, Integer> expected = new HashMap<>();
        LongStream.range(start, start + count).forEach(offset -> expected.put(key(partition, offset), 1));
        return expected;
    }

    private static String key(int partition, long offset) {
        return partition + ":" + offset;
    }
}
