package com.clickhouse.kafka.connect.sink;

import com.clickhouse.kafka.connect.ClickHouseSinkConnector;
import com.clickhouse.kafka.connect.sink.db.helper.ClickHouseHelperClient;
import com.clickhouse.kafka.connect.sink.helper.ClickHouseTestHelpers;
import com.clickhouse.kafka.connect.sink.helper.CreateTableStatement;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.json.JSONObject;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Debezium events that carry no row (truncate, or a null before/after struct) must not
 * reach ClickHouse. See https://github.com/ClickHouse/clickhouse-kafka-connect/issues/880.
 */
public class ClickHouseSinkTaskDebeziumTest extends ClickHouseBase {

    private static final Schema ROW_SCHEMA = SchemaBuilder.struct().optional()
            .field("id", Schema.INT32_SCHEMA)
            .field("name", Schema.STRING_SCHEMA)
            .build();

    private static final Schema SOURCE_SCHEMA = SchemaBuilder.struct().optional()
            .field("lsn", Schema.OPTIONAL_INT64_SCHEMA)
            .build();

    private static final Schema ENVELOPE_SCHEMA = SchemaBuilder.struct().name("server.db.orders.Envelope")
            .field("op", Schema.STRING_SCHEMA)
            .field("before", ROW_SCHEMA)
            .field("after", ROW_SCHEMA)
            .field("source", SOURCE_SCHEMA)
            .build();

    static Stream<Arguments> clientAndFormat() {
        return Stream.of(
                Arguments.of("V1", false),
                Arguments.of("V2", false),
                Arguments.of("V1", true),
                Arguments.of("V2", true));
    }

    private static Struct row(int id, String name) {
        return new Struct(ROW_SCHEMA).put("id", id).put("name", name);
    }

    private static SinkRecord event(String topic, long offset, String op, Struct before, Struct after) {
        Struct envelope = new Struct(ENVELOPE_SCHEMA)
                .put("op", op)
                .put("before", before)
                .put("after", after)
                .put("source", new Struct(SOURCE_SCHEMA).put("lsn", 10L + offset));
        return new SinkRecord(topic, 0, null, null, ENVELOPE_SCHEMA, envelope, offset,
                System.currentTimeMillis(), TimestampType.CREATE_TIME);
    }

    private Map<String, String> props(String clientVersion, boolean bypassRowBinary) {
        Map<String, String> props = getBaseProps();
        props.put(ClickHouseSinkConfig.DEBEZIUM_CDC_ENABLED, "true");
        props.put(ClickHouseSinkConnector.CLIENT_VERSION, clientVersion);
        props.put("bypassRowBinary", String.valueOf(bypassRowBinary));
        return props;
    }

    private void putEach(Map<String, String> props, List<SinkRecord> records) {
        ClickHouseSinkTask task = new ClickHouseSinkTask();
        task.start(props);
        try {
            for (SinkRecord record : records) {
                task.put(Collections.singletonList(record));
            }
        } finally {
            task.stop();
        }
    }

    private static List<SinkRecord> events(String topic) {
        return List.of(
                event(topic, 0, "c", null, row(1, "n")),
                event(topic, 1, "t", null, null),
                event(topic, 2, "d", null, null),
                event(topic, 3, "u", null, null),
                event(topic, 4, "u", row(1, "n"), row(1, "m")));
    }

    @ParameterizedTest(name = "client {0}, bypassRowBinary {1}")
    @MethodSource("clientAndFormat")
    public void eventsWithoutRowAreSkippedForRequiredColumns(String clientVersion, boolean bypassRowBinary) {
        Map<String, String> props = props(clientVersion, bypassRowBinary);
        ClickHouseHelperClient chc = ClickHouseTestHelpers.createClient(props);
        String topic = "debezium_skip_required_" + clientVersion + "_" + bypassRowBinary;
        ClickHouseTestHelpers.dropTable(chc, topic);
        CreateTableStatement.create()
                .tableName(topic)
                .column("id", "Int32")
                .column("name", "String")
                .column("_version", "UInt64")
                .column("is_deleted", "UInt8")
                .orderByColumn("id")
                .execute(chc);

        // Before the fix the truncate event failed the task: every column of its row is missing.
        putEach(props, events(topic));

        List<JSONObject> rows = ClickHouseTestHelpers.getAllRowsAsJson(chc, topic);
        assertEquals(2, rows.size(), rows.toString());
        rows.sort((a, b) -> Long.compare(a.getLong("_version"), b.getLong("_version")));
        assertEquals("n", rows.get(0).getString("name"));
        assertEquals("m", rows.get(1).getString("name"));
    }

    @ParameterizedTest(name = "client {0}, bypassRowBinary {1}")
    @MethodSource("clientAndFormat")
    public void eventsWithoutRowAreSkippedForNullableColumns(String clientVersion, boolean bypassRowBinary) {
        Map<String, String> props = props(clientVersion, bypassRowBinary);
        ClickHouseHelperClient chc = ClickHouseTestHelpers.createClient(props);
        String topic = "debezium_skip_nullable_" + clientVersion + "_" + bypassRowBinary;
        ClickHouseTestHelpers.dropTable(chc, topic);
        CreateTableStatement.create()
                .tableName(topic)
                .column("id", "Nullable(Int32)")
                .column("name", "Nullable(String)")
                .column("_version", "UInt64 DEFAULT 0")
                .column("is_deleted", "UInt8 DEFAULT 0")
                .orderByColumn("tuple()")
                .execute(chc);

        // Before the fix each event without a row was stored as a row of NULLs and defaults.
        putEach(props, events(topic));

        List<JSONObject> rows = ClickHouseTestHelpers.getAllRowsAsJson(chc, topic);
        assertEquals(2, rows.size(), rows.toString());
        for (JSONObject row : rows) {
            assertEquals(1, row.getInt("id"), row.toString());
        }
    }
}
