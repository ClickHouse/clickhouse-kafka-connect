package com.clickhouse.kafka.connect.sink.db;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.sink.ClickHouseSinkConfig;
import com.clickhouse.kafka.connect.sink.data.Data;
import com.clickhouse.kafka.connect.sink.data.Record;
import com.clickhouse.kafka.connect.sink.data.SchemaType;
import com.clickhouse.kafka.connect.sink.db.mapping.Column;
import com.clickhouse.kafka.connect.sink.db.mapping.Table;
import com.clickhouse.kafka.connect.util.Utils;
import com.clickhouse.kafka.connect.util.jmx.SinkTaskStatistics;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Unit tests for a stream failure that happens while a {@code DateTime} / {@code DateTime64} column
 * is being written from a string. With client V1 that is one of the places a write timeout lands
 * when the server stops reading the request body mid-insert (issue #921). None of these need a
 * running ClickHouse instance: the stream fails before a single byte reaches the server.
 */
public class ClickHouseWriterDateStreamFailureTest {

    private static final String TOPIC = "events-topic";
    private static final int PARTITION = 3;
    private static final long OFFSET = 42L;
    private static final String COLUMN_NAME = "created_at";
    private static final String VALID_TIMESTAMP = "2026-01-01T00:00:00.123456Z";
    private static final String WRITER_CONFIG_FIELD = "csc";
    // The message the V1 client's piped stream uses; Utils.handleException retries on this prefix.
    private static final String WRITE_TIMEOUT_MESSAGE = "Write timed out after 30000 ms";

    @ParameterizedTest
    @ValueSource(strings = {"DateTime", "DateTime64(6)"})
    public void streamFailureWhileWritingDateFromStringPropagatesAsIOException(String columnType) throws Exception {
        ClickHouseWriter writer = newWriter();
        IOException failure = new IOException(WRITE_TIMEOUT_MESSAGE);

        IOException thrown = assertThrows(IOException.class,
                () -> writer.doWriteColValue(column(columnType), failingStream(failure), validTimestamp(), false));

        // The parse succeeded, so this must not turn into the cause-less
        // "(Potentially) Not implemented conversion from STRING to DateTime64" DataException.
        assertSame(failure, thrown, "the stream failure must not be replaced by a conversion error");
    }

    @ParameterizedTest
    @ValueSource(strings = {"DateTime", "DateTime64(6)"})
    public void streamFailureWhileWritingDateFromStringIsRetriedNotDeadLettered(String columnType) throws Exception {
        ClickHouseWriter writer = newWriter();
        Table table = new Table("default", "events", false, List.of(column(columnType)), 1);

        Exception thrown = assertThrows(Exception.class,
                () -> writer.writeRecordsRowBinary(List.of(record(validTimestamp())), table,
                        failingStream(new IOException(WRITE_TIMEOUT_MESSAGE)), false));

        // Processing wraps an insert failure like this before it reaches the exception handler.
        Exception asSeenByHandler = new RuntimeException("query id", thrown);
        // With errors.tolerance=all, a failure that is not retried here sends the whole batch to the DLQ.
        assertThrows(RetriableException.class,
                () -> Utils.handleException(asSeenByHandler, true, false, Collections.emptySet(),
                        Collections.emptyList()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"DateTime", "DateTime64(6)"})
    public void unparseableDateStringIsStillADataException(String columnType) throws Exception {
        ClickHouseWriter writer = newWriter();
        Data value = new Data(Schema.STRING_SCHEMA, "not-a-date");

        assertThrows(DataException.class,
                () -> writer.doWriteColValue(column(columnType), new ByteArrayOutputStream(), value, false));
    }

    private static ClickHouseWriter newWriter() throws Exception {
        ClickHouseWriter writer = new ClickHouseWriter(new SinkTaskStatistics(0));
        // The DateTime64 branch reads dateTimeFormats from the config, which only start() sets, and
        // start() needs a server.
        Field config = ClickHouseWriter.class.getDeclaredField(WRITER_CONFIG_FIELD);
        config.setAccessible(true);
        config.set(writer, new ClickHouseSinkConfig(new HashMap<>()));
        return writer;
    }

    private static Column column(String columnType) {
        return Column.extractColumn(COLUMN_NAME, columnType, false, false, false);
    }

    private static Data validTimestamp() {
        return new Data(Schema.STRING_SCHEMA, VALID_TIMESTAMP);
    }

    private static OutputStream failingStream(IOException failure) {
        return new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw failure;
            }
        };
    }

    private static Record record(Data value) {
        Map<String, Data> jsonMap = new HashMap<>();
        jsonMap.put(COLUMN_NAME, value);
        SinkRecord sinkRecord = new SinkRecord(TOPIC, PARTITION, null, null, Schema.STRING_SCHEMA, "value", OFFSET);
        return Record.newRecord(SchemaType.SCHEMA_LESS, TOPIC, PARTITION, OFFSET, Collections.emptyList(), jsonMap,
                "default", sinkRecord);
    }
}
