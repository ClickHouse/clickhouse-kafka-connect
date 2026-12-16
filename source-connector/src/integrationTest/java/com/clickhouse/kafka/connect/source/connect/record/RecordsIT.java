package com.clickhouse.kafka.connect.source.connect.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseUnitSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RecordsIT {

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";

    private ClickHouseConnection connection;
    private String database;

    @BeforeEach
    void createDatabase() {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    private void sql(String statement) {
        connection.execute(statement.replace("{db}", database));
    }

    private List<SourceRecord> records(String table, String... keyValues)
            throws InterruptedException {
        // a part counts as present once it's older than a second (second resolution)
        Thread.sleep(2_100);
        Map<String, String> props = ClickHouseServer.props(database, table);
        for (int i = 0; i < keyValues.length; i += 2) {
            props.put(keyValues[i], keyValues[i + 1]);
        }
        SourceConfig config = new SourceConfig(props);
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
        ReadShape shape = ReadShape.of(metadata.snapshot().columns());
        IntervalSet blocks = IntervalSet.empty();
        for (Part part : metadata.activeParts()) {
            blocks = blocks.union(IntervalSet.range(part.minBlock(), part.maxBlock()));
        }
        List<ReadRow> rows =
                ClickHouseUnitSource.open(
                                connection,
                                config,
                                shape,
                                metadata.snapshot().table().orElseThrow(),
                                Validated.reads(Validators.builtIn()))
                        .read(ReadUnit.tile("all", blocks, List.of("id"), KeyRange.all(), null))
                        .rows();
        RecordBuilder builder = new RecordBuilder(config, shape);
        return rows.stream()
                .map(row -> builder.build(row, Map.of(), Map.of(), 0L))
                .collect(Collectors.toList());
    }

    private static Struct value(SourceRecord record) {
        return (Struct) record.value();
    }

    @Test
    void rowsMapEveryType() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.t (id UInt64, i8 Int8, u8 UInt8, u16 UInt16, u32 UInt32,"
                        + " i64 Int64, u64 UInt64, i256 Int256, u256 UInt256, d Decimal(10, 4),"
                        + " d256 Decimal256(10), f32 Float32, f64 Float64, b Bool, s String,"
                        + " fs FixedString(3), u UUID, ip4 IPv4, ip6 IPv6, ip6m IPv6, dt Date,"
                        + " d32 Date32, ts DateTime('Asia/Kolkata'),"
                        + " ts3 DateTime64(3, 'America/New_York'), ts6 DateTime64(6), ts9 DateTime64(9, 'UTC'), e Enum8('x' = 1, 'y''z' = 2),"
                        + " lcn LowCardinality(Nullable(String)), an Array(Nullable(Int32)),"
                        + " aa Array(Array(String)), m Map(String, Nullable(Int64)),"
                        + " tn Tuple(k String, v UInt8), tu Tuple(String, Int8), p Point, r Ring,"
                        + " saf SimpleAggregateFunction(sum, UInt64))"
                        + " ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql(
                "INSERT INTO {db}.t VALUES (1, -128, 255, 65535, 4294967295,"
                        + " -9223372036854775808, 18446744073709551615,"
                        + " '-57896044618658097711785492504343953926634992332820282019728792003956564819968',"
                        + " '115792089237316195423570985008687907853269984665640564039457584007913129639935',"
                        + " 1.5, -1.0000000001, nan, -inf, true, '', 'ab',"
                        + " '123e4567-e89b-12d3-a456-426614174000', '1.2.3.4', '2001:db8::1',"
                        + " '::ffff:1.2.3.4', '2149-06-06', '1900-01-01', '2024-01-01 05:30:00',"
                        + " fromUnixTimestamp64Milli(1730615400500), fromUnixTimestamp64Micro(-1234567), fromUnixTimestamp64Nano(-1234567899), 'y''z', NULL, [1, NULL],"
                        + " [['a'], []], map('a', NULL, 'b', 2), ('k', 1), ('u', -1), (1.5, -2),"
                        + " [(0, 0), (1, 1)], 7)");
        List<SourceRecord> records = records("t");
        assertEquals(1, records.size());
        Struct v = value(records.get(0));
        v.validate();
        assertEquals((byte) -128, v.get("i8"));
        assertEquals((short) 255, v.get("u8"));
        assertEquals(65535, v.get("u16"));
        assertEquals(4294967295L, v.get("u32"));
        assertEquals(Long.MIN_VALUE, v.get("i64"));
        assertEquals(new BigDecimal("18446744073709551615"), v.get("u64"));
        assertEquals(new BigDecimal(BigInteger.TWO.pow(255).negate()), v.get("i256"));
        assertEquals(
                new BigDecimal(BigInteger.TWO.pow(256).subtract(BigInteger.ONE)), v.get("u256"));
        assertEquals(new BigDecimal("1.5000"), v.get("d"));
        assertEquals(new BigDecimal("-1.0000000001"), v.get("d256"));
        assertEquals(Float.NaN, v.get("f32"));
        assertEquals(Double.NEGATIVE_INFINITY, v.get("f64"));
        assertEquals(true, v.get("b"));
        assertEquals("", v.get("s"));
        assertEquals("ab\u0000", v.get("fs"));
        assertEquals("123e4567-e89b-12d3-a456-426614174000", v.get("u"));
        assertEquals("1.2.3.4", v.get("ip4"));
        assertEquals("2001:db8::1", v.get("ip6"));
        assertEquals("::ffff:1.2.3.4", v.get("ip6m"));
        assertEquals(days("2149-06-06"), v.get("dt"));
        assertEquals(days("1900-01-01"), v.get("d32"));
        assertEquals(new Date(1_704_067_200_000L), v.get("ts"));
        assertEquals(new Date(1_730_615_400_500L), v.get("ts3"));
        assertEquals(-1_234_567L, v.get("ts6"));
        assertEquals(-1_234_567_899L, v.get("ts9"));
        assertEquals("y'z", v.get("e"));
        assertNull(v.get("lcn"));
        assertEquals(Arrays.asList(1, null), v.get("an"));
        assertEquals(List.of(List.of("a"), List.of()), v.get("aa"));
        Map<?, ?> m = (Map<?, ?>) v.get("m");
        assertEquals(List.of("a", "b"), List.copyOf(m.keySet()));
        assertNull(m.get("a"));
        assertEquals(2L, m.get("b"));
        assertEquals("k", v.getStruct("tn").get("k"));
        assertEquals((short) 1, v.getStruct("tn").get("v"));
        assertEquals((byte) -1, v.getStruct("tu").get("_2"));
        assertEquals(-2.0, v.getStruct("p").get("y"));
        assertEquals(1.0, ((Struct) ((List<?>) v.get("r")).get(1)).get("x"));
        assertEquals(new BigDecimal(7), v.get("saf"));
        assertTrue(
                records.get(0)
                        .headers()
                        .lastWithName(RecordBuilder.ID_HEADER)
                        .value()
                        .toString()
                        .startsWith("all:"));
    }

    private static Date days(String date) {
        return new Date(LocalDate.parse(date).toEpochDay() * 86_400_000L);
    }

    @Test
    void duplicateMapKeysFailInStrictModeAndSurviveAsEntries() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.m (id UInt64, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.m VALUES (1, map('a', 1, 'a', 2))");
        DataException e = assertThrows(DataException.class, () -> records("m"));
        assertTrue(
                e.getMessage().contains("column m has a Map with a duplicate key 'a'"),
                e.getMessage());

        List<?> entries =
                (List<?>) value(records("m", SourceConfig.MAP_MODE, "entries").get(0)).get("m");
        assertEquals(2, entries.size());
        assertEquals((short) 1, ((Struct) entries.get(0)).get("value"));
        assertEquals((short) 2, ((Struct) entries.get(1)).get("value"));
    }

    @Test
    void stringModeSendsBigIntegersAsText() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.b (id UInt64, u UInt128) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql(
                "INSERT INTO {db}.b VALUES (18446744073709551615, '340282366920938463463374607431768211455')");
        Struct v = value(records("b", SourceConfig.BIGINT_MODE, "string").get(0));
        assertEquals("18446744073709551615", v.get("id"));
        assertEquals("340282366920938463463374607431768211455", v.get("u"));
    }
}
