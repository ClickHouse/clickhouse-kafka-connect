package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.connect.TaskFactory;
import com.clickhouse.kafka.connect.source.connect.TaskParts;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Every type the connector sends, through each value converter the sink supports: the connector's
 * record, the converter's bytes, and the record the converter reads back from them. Each column is
 * sent on its own, so one column a converter can't write doesn't hide the others. The connector
 * refuses to start with exactly the columns whose values don't come back.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConverterRoundTripIT {

    private static final String COLUMNS =
            "id Int32, b Bool, i8 Int8, u8 UInt8, i16 Int16, u16 UInt16, i32 Int32, u32 UInt32,"
                    + " i64 Int64, u64 UInt64, i128 Int128, u128 UInt128, i256 Int256,"
                    + " u256 UInt256, d32 Decimal(9, 2), d64 Decimal(18, 4),"
                    + " d128 Decimal(38, 10), d256 Decimal(76, 20), f32 Float32, f64 Float64,"
                    + " s String, fs FixedString(4), u UUID, ip4 IPv4, ip6 IPv6, dt Date,"
                    + " dt32 Date32, ts DateTime('UTC'), ts3 DateTime64(3, 'UTC'),"
                    + " ts6 DateTime64(6, 'UTC'), ts9 DateTime64(9, 'UTC'),"
                    + " e8 Enum8('a' = 1, 'b' = 2), e16 Enum16('x' = 1000, 'y' = -1000),"
                    + " lc LowCardinality(String), n_i32 Nullable(Int32), n_s Nullable(String),"
                    + " n_d Nullable(Decimal(10, 2)), n_ts Nullable(DateTime64(3, 'UTC')),"
                    + " a_i32 Array(Int32), a_n Array(Nullable(Int32)), a_s Array(String),"
                    + " aa Array(Array(Int32)), a_t Array(Tuple(a Int32, b String)),"
                    + " t Tuple(a Int32, b String), tu Tuple(Int8, String),"
                    + " m_s Map(String, Int64), m_i Map(Int32, String), m_u Map(UUID, String),"
                    + " m_d Map(Date, String), m_a Map(LowCardinality(String), Array(Int32)),"
                    + " m_n Map(String, Nullable(Int32)), p Point, r Ring, ls LineString,"
                    + " poly Polygon, mpoly MultiPolygon, saf SimpleAggregateFunction(max, Int32),"
                    + " m_t Map(String, Tuple(a Int32, b String)), t_n Tuple(a Nullable(Int32), b String),"
                    + " n_dt Nullable(Date), `my col` Int32, t_sp Tuple(`x y` Int32, b String),"
                    + " nst Nested(a Int32, b String), `1c` Int32";

    private static final List<String> ROWS =
            List.of(
                    "(1, true, -128, 255, -32768, 65535, -2147483648, 4294967295,"
                            + " -9223372036854775808, 18446744073709551615,"
                            + " '-170141183460469231731687303715884105728',"
                            + " '340282366920938463463374607431768211455',"
                            + " '-57896044618658097711785492504343953926634992332820282019728792003956564819968',"
                            + " '115792089237316195423570985008687907853269984665640564039457584007913129639935',"
                            + " -9999999.99, 99999999999999.9999,"
                            + " '-9999999999999999999999999999.9999999999',"
                            + " '12345678901234567890123456789012345678901234567890.12345678901234567890',"
                            + " 3.4028235e38, -1.7976931348623157e308, 'héllo \\n \"q\"', 'ab',"
                            + " '123e4567-e89b-12d3-a456-426614174000', '255.255.255.255',"
                            + " '2001:db8::ff00:42:8329', '2149-06-06', '1900-01-01',"
                            + " '2106-02-07 06:28:15', '2299-12-31 23:59:59.999',"
                            + " fromUnixTimestamp64Micro(-1234567), fromUnixTimestamp64Nano(-1234567899),"
                            + " 'b', 'y', 'low', -1, 'x', 12.34, '2024-01-01 00:00:00.001',"
                            + " [1, -1], [1, NULL], ['', 'z'], [[1], [], [2, 3]], [(1, 'one')],"
                            + " (7, 'seven'), (-1, 'neg'), map('a', 1, 'b', -1), map(1, 'x', -2, 'y'),"
                            + " map('123e4567-e89b-12d3-a456-426614174000', 'u'),"
                            + " map('2024-02-29', 'leap'), map('k', [1, 2]), map('n', NULL, 'v', 3),"
                            + " (1.5, -2), [(0, 0), (1, 1)], [(0, 0), (2, 2)], [[(0, 0), (1, 0), (1, 1)]],"
                            + " [[[(0, 0), (1, 0), (1, 1)]]], 9, map('k', (1, 'a')), (1, 'x'), '2024-01-01',"
                            + " 5, (1, 'a'), [1, 2], ['x', 'y'], 7)",
                    "(2, false, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, nan, -0.0, '', '',"
                            + " '00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', '1970-01-01',"
                            + " '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00',"
                            + " '1970-01-01 00:00:00', '1970-01-01 00:00:00', 'a', 'x', '', NULL,"
                            + " NULL, NULL, NULL, [], [], [], [], [], (0, ''), (0, ''), map(), map(),"
                            + " map(), map(), map(), map(), (nan, -0.0), [(-0.0, 0)], [(nan, 0)],"
                            + " [[(-0.0, 0)]], [[[(-0.0, 0)]]], 0, map(), (NULL, ''), NULL, 0, (0, ''), [], [], 0)",
                    "(3, true, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0.01, 0.0001, 0.0000000001,"
                            + " 0.00000000000000000001, inf, -inf, 'x', 'abcd',"
                            + " 'ffffffff-ffff-ffff-ffff-ffffffffffff', '1.2.3.4', '::ffff:1.2.3.4',"
                            + " '2000-01-01', '2299-12-31', '2000-01-01 00:00:01',"
                            + " '1900-01-01 00:00:00.001', '2000-01-01 00:00:00.000001',"
                            + " '2000-01-01 00:00:00.000000001', 'a', 'y', 'z', 0, 'zero', 0, NULL,"
                            + " [0], [NULL], ['a'], [[]], [(0, '')], (1, 'a'), (1, 'b'), map('', 0),"
                            + " map(0, ''), map('00000000-0000-0000-0000-000000000000', ''),"
                            + " map('1970-01-01', ''), map('', []), map('', 0), (0, 0), [], [], [], [], -1,"
                            + " map('', (0, '')), (0, 'z'), NULL, -1, (-1, ''), [0], [''], -1)");

    // the geometry types are made of Float64
    private static final Set<String> FLOATS = Set.of("f32", "f64", "p", "r", "ls", "poly", "mpoly");
    private static final Set<String> DECIMALS = Set.of("d32", "d64", "d128", "d256", "n_d");
    private static final Set<String> BIG_INTEGERS = Set.of("u64", "i128", "u128", "i256", "u256");
    private static final Set<String> NESTED_ARRAYS = Set.of("aa", "poly", "mpoly");
    // a flattened Nested column is named nst.a; Avro and Protobuf names are identifiers
    private static final Set<String> NOT_IDENTIFIERS =
            Set.of("my col", "t_sp", "nst.a", "nst.b", "1c");
    private static final String CONVERTER_CAPABILITY = "column.converter-capability";

    private ClickHouseConnection connection;
    private String database;

    @BeforeAll
    void createTable() throws InterruptedException {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
        connection.execute(
                "CREATE TABLE "
                        + database
                        + ".t ("
                        + COLUMNS
                        + ") ENGINE = MergeTree ORDER BY id"
                        + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1");
        connection.execute("INSERT INTO " + database + ".t VALUES " + String.join(", ", ROWS));
        // a part counts as present once it's older than a second (second resolution)
        Thread.sleep(2_100);
    }

    @AfterAll
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    @ParameterizedTest
    @EnumSource(ValueConverter.class)
    void everyTypeComesBackExactlyOrIsAKnownLoss(ValueConverter converter) {
        assertKnownLosses(converter, false, Map.of());
    }

    @ParameterizedTest
    @EnumSource(ValueConverter.class)
    void bigIntegersAsTextAndMapsAsEntriesComeBackExactlyOrAreAKnownLoss(ValueConverter converter) {
        assertKnownLosses(
                converter,
                true,
                Map.of(SourceConfig.BIGINT_MODE, "string", SourceConfig.MAP_MODE, "entries"));
    }

    private void assertKnownLosses(
            ValueConverter converter, boolean textModes, Map<String, String> modes) {
        Map<String, String> valueLosses = new TreeMap<>();
        Map<String, String> labelLosses = new TreeMap<>();
        roundTrips(converter, modes, valueLosses, labelLosses);
        // a column whose value is lost doesn't also count for its label
        labelLosses.keySet().removeAll(valueLosses.keySet());
        String losses = "values: " + valueLosses + ", labels: " + labelLosses;
        Set<String> valuesLost = valueLosses.keySet();
        assertEquals(valueLosses(converter, textModes), valuesLost, losses);
        assertEquals(labelLosses(converter, textModes), labelLosses.keySet(), losses);
        assertEquals(
                union(valuesLost, recordLosses(converter, textModes)),
                refusedAtStart(converter, modes),
                losses);
    }

    // the columns a converter can't write next to the record's other columns, which a test of one
    // column at a time doesn't see (AvroMapEntriesIT)
    static Set<String> recordLosses(ValueConverter converter, boolean textModes) {
        switch (converter) {
            case JSON_WITH_SCHEMAS:
            case JSON_WITHOUT_SCHEMAS:
            case JSON_SCHEMA:
            case PROTOBUF:
            case PROTOBUF_OPTIONAL_NULLABLES:
                return Set.of();
            case AVRO:
                // a second type of Map with keys that aren't text (m_i's is the first)
                return textModes ? Set.of() : Set.of("m_d");
            default:
                throw new IllegalArgumentException(converter.name());
        }
    }

    // the columns the connector refuses to start with, set up to send through this converter
    private Set<String> refusedAtStart(ValueConverter converter, Map<String, String> modes) {
        Map<String, String> props = ClickHouseServer.props(database, "t");
        props.putAll(modes);
        props.putAll(converter.connectorProps());
        SourceConfig config = new SourceConfig(props);
        RecordFormat format = RecordFormat.of(ConnectorFactory.converters(config), config);
        return new Checkpoints(Validators.builtIn())
                        .table(new ClickHouseMetadata(connection, config).snapshot(), format)
                        .violations()
                        .stream()
                        .filter(v -> v.ruleId().equals(CONVERTER_CAPABILITY))
                        .map(
                                v ->
                                        v.message()
                                                .substring(
                                                        "column ".length(),
                                                        v.message().indexOf(" (")))
                        .collect(Collectors.toCollection(TreeSet::new));
    }

    // the columns whose values a converter doesn't bring back exactly
    private static Set<String> valueLosses(ValueConverter converter, boolean textModes) {
        switch (converter) {
            case JSON_WITH_SCHEMAS:
            case JSON_SCHEMA:
                // NaN, the infinities and -0.0 come back as 0.0
                return FLOATS;
            case JSON_WITHOUT_SCHEMAS:
                // decimals come back as base64 text, Maps with other than text keys as lists
                return union(
                        FLOATS,
                        DECIMALS,
                        textModes ? Set.of() : BIG_INTEGERS,
                        textModes ? Set.of() : Set.of("m_i", "m_d"));
            case AVRO:
                return NOT_IDENTIFIERS;
            case PROTOBUF:
                // a null scalar comes back as 0 or empty, a null array element fails
                return union(
                        NOT_IDENTIFIERS,
                        NESTED_ARRAYS,
                        Set.of("a_n", "n_i32", "n_s", "t_n", "m_n"),
                        textModes ? Set.of() : Set.of("m_a"));
            case PROTOBUF_OPTIONAL_NULLABLES:
                // a Map's values aren't fields: Nullable or array values still don't come back
                return union(
                        NOT_IDENTIFIERS,
                        NESTED_ARRAYS,
                        Set.of("a_n"),
                        textModes ? Set.of() : Set.of("m_a", "m_n"));
            default:
                throw new IllegalArgumentException(converter.name());
        }
    }

    // the columns whose values come back exactly, but without the type label of their schema
    private static Set<String> labelLosses(ValueConverter converter, boolean textModes) {
        switch (converter) {
            case JSON_WITH_SCHEMAS:
            case JSON_WITHOUT_SCHEMAS:
            case JSON_SCHEMA:
            case AVRO:
                return Set.of();
            case PROTOBUF:
            case PROTOBUF_OPTIONAL_NULLABLES:
                // Protobuf keeps only Connect's own logical types (Decimal, Date, Timestamp)
                return union(
                        Set.of("u", "ip4", "ip6", "e8", "e16", "ts6", "ts9"),
                        textModes ? Set.of("m_u") : Set.of());
            default:
                throw new IllegalArgumentException(converter.name());
        }
    }

    @SafeVarargs
    private static Set<String> union(Set<String>... sets) {
        Set<String> all = new TreeSet<>();
        for (Set<String> set : sets) {
            all.addAll(set);
        }
        return all;
    }

    // column -> how its values came back wrong, and how its labels did, for every column
    private void roundTrips(
            ValueConverter valueConverter,
            Map<String, String> modes,
            Map<String, String> valueLosses,
            Map<String, String> labelLosses) {
        // without a value converter in the settings, the task's checks let every column through
        Map<String, String> props = ClickHouseServer.props(database, "t");
        props.remove(ClickHouseServer.VALUE_CONVERTER);
        props.putAll(modes);
        Converter converter = valueConverter.create();
        for (SourceRecord record : records(props)) {
            Struct value = (Struct) record.value();
            String row = "row " + value.get("id") + " ";
            for (Field field : value.schema().fields()) {
                ConnectValues.Comparison back = roundTrip(converter, value, field);
                back.value().ifPresent(d -> valueLosses.putIfAbsent(field.name(), row + d));
                back.label().ifPresent(d -> labelLosses.putIfAbsent(field.name(), row + d));
            }
        }
    }

    private static ConnectValues.Comparison roundTrip(
            Converter converter, Struct value, Field field) {
        Schema schema =
                SchemaBuilder.struct()
                        .name(value.schema().name())
                        .field(field.name(), field.schema())
                        .build();
        Struct sent = new Struct(schema).put(field.name(), value.get(field));
        String topic = "rt-" + field.name() + "-" + UUID.randomUUID();
        SchemaAndValue back;
        try {
            byte[] bytes = converter.fromConnectData(topic, schema, sent);
            back = converter.toConnectData(topic, bytes);
        } catch (RuntimeException e) {
            return ConnectValues.Comparison.lost(
                    e.getClass().getSimpleName() + ": " + e.getMessage());
        }
        // the column's own schema and value; the record's name isn't the column's
        if (back.schema() == null) {
            return ConnectValues.compare(
                    field.schema(),
                    value.get(field),
                    null,
                    ((Map<?, ?>) back.value()).get(field.name()));
        }
        if (back.schema().field(field.name()) == null) {
            return ConnectValues.Comparison.lost(": the field didn't come back");
        }
        return ConnectValues.compare(
                field.schema(),
                value.get(field),
                back.schema().field(field.name()).schema(),
                ((Struct) back.value()).get(field.name()));
    }

    static List<SourceRecord> records(Map<String, String> props) {
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection connection = ClickHouseConnection.open(config);
                TaskParts task = TaskFactory.create(config)) {
            IntervalSet blocks = IntervalSet.empty();
            for (Part part : new ClickHouseMetadata(connection, config).activeParts()) {
                blocks = blocks.union(IntervalSet.range(part.minBlock(), part.maxBlock()));
            }
            List<ReadRow> rows =
                    task.reads()
                            .read(ReadUnit.tile("all", blocks, List.of("id"), KeyRange.all(), null))
                            .rows();
            return rows.stream()
                    .map(row -> task.records().build(row, Map.of(), Map.of(), 0L))
                    .collect(Collectors.toList());
        }
    }
}
