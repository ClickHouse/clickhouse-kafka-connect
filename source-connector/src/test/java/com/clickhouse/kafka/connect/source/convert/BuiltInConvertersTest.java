package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.BigIntMode;
import com.clickhouse.kafka.connect.source.config.MapMode;
import com.clickhouse.kafka.connect.source.config.TypeLabels;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;
import org.junit.jupiter.api.Test;

class BuiltInConvertersTest {

    private static final BuiltInConverters DEFAULTS =
            new BuiltInConverters(TypeLabels.DEBEZIUM, BigIntMode.DECIMAL, MapMode.STRICT);

    private static ColumnType type(String clickHouseType) {
        return DEFAULTS.forColumn("c", clickHouseType);
    }

    @Test
    void integersKeepOrWidenTheirWidth() {
        assertEquals(Schema.Type.INT8, type("Int8").schema().type());
        assertEquals(Schema.Type.INT16, type("UInt8").schema().type());
        assertEquals(Schema.Type.INT32, type("UInt16").schema().type());
        assertEquals(Schema.Type.INT64, type("UInt32").schema().type());
        assertEquals(Schema.Type.INT64, type("Int64").schema().type());
        assertEquals((short) 255, type("UInt8").toConnect((short) 255));
        assertEquals(65535, type("UInt16").toConnect(65535));
        assertEquals(4294967295L, type("UInt32").toConnect(4294967295L));
        assertEquals(Schema.Type.FLOAT32, type("BFloat16").schema().type());
        assertEquals(Double.NaN, type("Float64").toConnect(Double.NaN));
    }

    @Test
    void bigIntegersAreExactInBothModes() {
        BigInteger uint64Max = new BigInteger("18446744073709551615");
        BigInteger int256Min = BigInteger.TWO.pow(255).negate();
        assertEquals(new BigDecimal(uint64Max), type("UInt64").toConnect(uint64Max));
        assertEquals(new BigDecimal(int256Min), type("Int256").toConnect(int256Min));
        assertEquals(Decimal.LOGICAL_NAME, type("UInt64").schema().name());

        BuiltInConverters strings =
                new BuiltInConverters(TypeLabels.DEBEZIUM, BigIntMode.STRING, MapMode.STRICT);
        ColumnType uint64 = strings.forColumn("c", "UInt64");
        assertEquals(Schema.Type.STRING, uint64.schema().type());
        assertEquals("18446744073709551615", uint64.toConnect(uint64Max));
        assertEquals(int256Min.toString(), strings.forColumn("c", "Int256").toConnect(int256Min));
    }

    @Test
    void decimalSchemaCarriesItsPrecision() {
        assertEquals("20", precision(type("UInt64")));
        assertEquals("39", precision(type("Int128")));
        assertEquals("39", precision(type("UInt128")));
        assertEquals("77", precision(type("Int256")));
        assertEquals("78", precision(type("UInt256")));
        assertEquals("18", precision(type("Decimal(18, 4)")));
        assertEquals("76", precision(type("Decimal256(10)")));
        assertEquals("4", type("Decimal(18, 4)").schema().parameters().get(Decimal.SCALE_FIELD));
    }

    private static String precision(ColumnType type) {
        return type.schema().parameters().get("connect.decimal.precision");
    }

    @Test
    void decimalTakesTheColumnScale() {
        assertEquals(
                new BigDecimal("1.5000"), type("Decimal(10, 4)").toConnect(new BigDecimal("1.5")));
        assertThrows(
                DataException.class,
                () -> type("Decimal(10, 2)").toConnect(new BigDecimal("1.234")));
    }

    @Test
    void datesBefore1970AreExact() {
        Object date = type("Date32").toConnect(LocalDate.of(1900, 1, 1));
        assertEquals(new Date(LocalDate.of(1900, 1, 1).toEpochDay() * 86_400_000L), date);
        assertEquals(org.apache.kafka.connect.data.Date.LOGICAL_NAME, type("Date").schema().name());
    }

    @Test
    void dateTimeIsTheInstantInMillis() {
        ZonedDateTime fallBack =
                ZonedDateTime.of(2024, 11, 3, 1, 30, 0, 500_000_000, ZoneId.of("America/New_York"))
                        .withLaterOffsetAtOverlap();
        ColumnType millis = type("DateTime64(3, 'America/New_York')");
        assertEquals(Timestamp.LOGICAL_NAME, millis.schema().name());
        assertEquals(new Date(fallBack.toInstant().toEpochMilli()), millis.toConnect(fallBack));
        ZonedDateTime kolkata =
                ZonedDateTime.of(1969, 12, 31, 23, 0, 0, 0, ZoneId.of("Asia/Kolkata"));
        assertEquals(
                new Date(kolkata.toInstant().toEpochMilli()),
                type("DateTime('Asia/Kolkata')").toConnect(kolkata));
    }

    @Test
    void finerDateTime64IsMicrosecondsSinceTheEpoch() {
        ColumnType micros = type("DateTime64(6, 'UTC')");
        assertEquals(Schema.Type.INT64, micros.schema().type());
        assertEquals("io.debezium.time.MicroTimestamp", micros.schema().name());
        ZonedDateTime before1970 =
                ZonedDateTime.ofInstant(
                        java.time.Instant.ofEpochSecond(-2, 765_433_000), ZoneId.of("UTC"));
        assertEquals(-1_234_567L, micros.toConnect(before1970));
        ZonedDateTime late =
                ZonedDateTime.of(2299, 12, 31, 23, 59, 59, 999_999_000, ZoneId.of("Asia/Kolkata"));
        assertEquals(
                late.toEpochSecond() * 1_000_000L + 999_999L,
                type("DateTime64(6)").toConnect(late));
        assertEquals(Schema.Type.INT64, type("DateTime64(4)").schema().type());
        BuiltInConverters clickhouse =
                new BuiltInConverters(TypeLabels.CLICKHOUSE, BigIntMode.DECIMAL, MapMode.STRICT);
        assertEquals(
                "clickhouse.MicroTimestamp",
                clickhouse.forColumn("c", "DateTime64(5)").schema().name());
        assertEquals(Timestamp.LOGICAL_NAME, type("DateTime64(3)").schema().name());
    }

    @Test
    void nanosecondDateTime64IsNanosecondsSinceTheEpoch() {
        ColumnType nanos = type("DateTime64(9, 'UTC')");
        assertEquals(Schema.Type.INT64, nanos.schema().type());
        assertEquals("io.debezium.time.NanoTimestamp", nanos.schema().name());
        ZonedDateTime before1970 =
                ZonedDateTime.ofInstant(
                        java.time.Instant.ofEpochSecond(-2, 765_432_101), ZoneId.of("UTC"));
        assertEquals(-1_234_567_899L, nanos.toConnect(before1970));
        ZonedDateTime last =
                ZonedDateTime.ofInstant(
                        java.time.Instant.ofEpochSecond(Long.MAX_VALUE / 1_000_000_000L, 0),
                        ZoneId.of("UTC"));
        assertEquals(Long.MAX_VALUE / 1_000_000_000L * 1_000_000_000L, nanos.toConnect(last));
        assertEquals(Schema.Type.INT64, type("DateTime64(7)").schema().type());
        BuiltInConverters clickhouse =
                new BuiltInConverters(TypeLabels.CLICKHOUSE, BigIntMode.DECIMAL, MapMode.STRICT);
        assertEquals(
                "clickhouse.NanoTimestamp",
                clickhouse.forColumn("c", "DateTime64(8)").schema().name());
    }

    @Test
    void instantsBeyondNanosecondRangeAreADataException() {
        // DateTime64(7) and (8) reach 2299; INT64 nanoseconds end in April 2262
        ZonedDateTime farFuture = ZonedDateTime.of(2299, 1, 1, 0, 0, 0, 0, ZoneId.of("UTC"));
        DataException e =
                assertThrows(DataException.class, () -> type("DateTime64(8)").toConnect(farFuture));
        assertTrue(e.getMessage().contains("column c"), e.getMessage());
        assertTrue(e.getMessage().contains("2299-01-01"), e.getMessage());
    }

    @Test
    void uuidAndEnumUseTheProfileNames() {
        UUID id = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        assertEquals("io.debezium.data.Uuid", type("UUID").schema().name());
        assertEquals(id.toString(), type("UUID").toConnect(id));
        ColumnType kind = type("Enum8('a' = 1, 'b''c' = 2)");
        assertEquals("io.debezium.data.Enum", kind.schema().name());
        assertEquals("a,b'c", kind.schema().parameters().get("allowed"));
        assertEquals("b'c", kind.toConnect("b'c"));

        BuiltInConverters clickhouse =
                new BuiltInConverters(TypeLabels.CLICKHOUSE, BigIntMode.DECIMAL, MapMode.STRICT);
        assertEquals("clickhouse.UUID", clickhouse.forColumn("c", "UUID").schema().name());
        Schema enumSchema = clickhouse.forColumn("c", "Enum16('x' = 1)").schema();
        assertEquals("clickhouse.Enum", enumSchema.name());
        assertNull(enumSchema.parameters());
        assertEquals(Schema.Type.STRING, type("FixedString(3)").schema().type());
    }

    @Test
    void ipv6IsCompressedAndKeepsMappedIpv4() throws Exception {
        assertEquals("clickhouse.IPv6", type("IPv6").schema().name());
        assertEquals("::1", type("IPv6").toConnect(InetAddress.getByName("::1")));
        assertEquals(
                "2001:db8::ff00:42:8329",
                type("IPv6")
                        .toConnect(
                                InetAddress.getByName("2001:0db8:0000:0000:0000:ff00:0042:8329")));
        assertEquals("1:0:0:1::", type("IPv6").toConnect(InetAddress.getByName("1:0:0:1:0:0:0:0")));
        assertEquals("::ffff:1.2.3.4", type("IPv6").toConnect(InetAddress.getByName("1.2.3.4")));
        assertEquals("1.2.3.4", type("IPv4").toConnect(InetAddress.getByName("1.2.3.4")));
        assertEquals("clickhouse.IPv4", type("IPv4").schema().name());
    }

    @Test
    void nullableAndLowCardinalityAreTransparent() {
        ColumnType text = type("LowCardinality(Nullable(String))");
        assertEquals(Schema.Type.STRING, text.schema().type());
        assertTrue(text.schema().isOptional());
        assertNull(text.toConnect(null));
        assertEquals("", text.toConnect(""));
        assertThrows(DataException.class, () -> type("String").toConnect(null));
        assertEquals(
                Schema.Type.INT64, type("SimpleAggregateFunction(sum, UInt32)").schema().type());
    }

    @Test
    void nullsInsideContainersAreOptional() {
        ColumnType array = type("Array(Nullable(Int32))");
        assertTrue(array.schema().valueSchema().isOptional());
        assertEquals(Arrays.asList(1, null, 3), array.toConnect(Arrays.asList(1, null, 3)));
        assertEquals(List.of(1, 2), array.toConnect(new int[] {1, 2}));

        ColumnType map = type("Map(String, Nullable(Int64))");
        assertTrue(map.schema().valueSchema().isOptional());
        Object entries = List.of(new Object[] {"a", null}, new Object[] {"b", 2L});
        Map<?, ?> value = (Map<?, ?>) map.toConnect(entries);
        assertEquals(List.of("a", "b"), List.copyOf(value.keySet()));
        assertNull(value.get("a"));
    }

    @Test
    void namedAndUnnamedTuplesBecomeStructs() {
        ColumnType named = type("Tuple(id Int8, name String)");
        Struct struct = (Struct) named.toConnect(new Object[] {(byte) 1, "x"});
        assertEquals((byte) 1, struct.get("id"));
        assertEquals("x", struct.get("name"));

        Struct unnamed = (Struct) type("Tuple(Int8, String)").toConnect(List.of((byte) 2, "y"));
        assertEquals((byte) 2, unnamed.get("_1"));
        assertEquals("y", unnamed.get("_2"));
        unnamed.validate();
    }

    @Test
    void geoTypesBecomeNestedPoints() {
        Struct point = (Struct) type("Point").toConnect(new double[] {1.5, -2.0});
        assertEquals(1.5, point.get("x"));
        assertEquals(-2.0, point.get("y"));
        List<?> ring = (List<?>) type("Ring").toConnect(new double[][] {{0, 0}, {1, 1}});
        assertEquals(1.0, ((Struct) ring.get(1)).get("y"));
        Schema multiPolygon = type("MultiPolygon").schema();
        assertEquals(Schema.Type.ARRAY, multiPolygon.valueSchema().valueSchema().type());
        assertEquals(
                Schema.Type.STRUCT, multiPolygon.valueSchema().valueSchema().valueSchema().type());
    }

    @Test
    void mapStrictRefusesDuplicateKeys() {
        Object entries = List.of(new Object[] {"a", (short) 1}, new Object[] {"a", (short) 2});
        DataException e =
                assertThrows(
                        DataException.class, () -> type("Map(String, UInt8)").toConnect(entries));
        assertTrue(e.getMessage().contains("duplicate key"), e.getMessage());
    }

    @Test
    void mapEntriesKeepDuplicatesInOrder() {
        BuiltInConverters entriesMode =
                new BuiltInConverters(TypeLabels.DEBEZIUM, BigIntMode.DECIMAL, MapMode.ENTRIES);
        ColumnType map = entriesMode.forColumn("c", "Map(String, UInt8)");
        assertEquals(Schema.Type.ARRAY, map.schema().type());
        List<?> value =
                (List<?>)
                        map.toConnect(
                                List.of(
                                        new Object[] {"a", (short) 1},
                                        new Object[] {"a", (short) 2}));
        assertEquals(2, value.size());
        assertEquals("a", ((Struct) value.get(1)).get("key"));
        assertEquals((short) 2, ((Struct) value.get(1)).get("value"));
    }

    @Test
    void unsupportedTypesAreNamed() {
        for (String type :
                List.of(
                        "JSON",
                        "Variant(String, UInt8)",
                        "Dynamic",
                        "Time",
                        "Time64(3)",
                        "IntervalDay",
                        "AggregateFunction(sum, UInt64)",
                        "Array(Map(String, UInt8))",
                        "Map(String, Map(String, UInt8))",
                        "Array(Point)",
                        "Array(Array(Point))",
                        "Array(IPv6)",
                        "Array(Nullable(IPv6))",
                        "Foo")) {
            assertTrue(BuiltInConverters.refusalOf(type).isPresent(), type);
            assertThrows(IllegalArgumentException.class, () -> type(type), type);
        }
        assertTrue(BuiltInConverters.refusalOf("JSON").get().contains("JSON is not supported yet"));
        assertTrue(BuiltInConverters.refusalOf("DateTime64(9, 'UTC')").isEmpty());
        assertTrue(BuiltInConverters.refusalOf("DateTime64(3)").isEmpty());
        assertTrue(BuiltInConverters.refusalOf("DateTime64(6)").isEmpty());
        assertTrue(BuiltInConverters.refusalOf("Map(String, Array(UInt8))").isEmpty());
        assertTrue(BuiltInConverters.refusalOf("Array(Ring)").isEmpty());
        assertTrue(BuiltInConverters.refusalOf("Tuple(p Point, ip IPv6)").isEmpty());
    }

    @Test
    void unexpectedClientClassIsADataException() {
        DataException e = assertThrows(DataException.class, () -> type("Int32").toConnect("1"));
        assertTrue(e.getMessage().contains("java.lang.String"), e.getMessage());
    }
}
