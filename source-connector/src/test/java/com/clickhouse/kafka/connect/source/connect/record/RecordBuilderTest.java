package com.clickhouse.kafka.connect.source.connect.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.RowId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

class RecordBuilderTest {

    private static RecordBuilder builder(SourceConfig config, ReadShape shape) {
        return new RecordBuilder(
                config, shape, ConverterChain.builtIn(BuiltInConverters.of(config)));
    }

    private static final List<Column> COLUMNS =
            List.of(
                    new Column("id", "UInt64", "", "", true),
                    new Column("tenant", "LowCardinality(String)", "", "", true),
                    new Column("note", "Nullable(String)", "DEFAULT", "NULL", false),
                    new Column("total", "UInt64", "MATERIALIZED", "1", false));

    private static final ReadShape SHAPE = ReadShape.of(COLUMNS);

    private static final Map<String, ?> PARTITION = Map.of("t", "shop.orders");
    private static final Map<String, ?> OFFSET = Map.of("v", 1);

    private static SourceConfig config(String... keyValues) {
        Map<String, String> props = new HashMap<>();
        props.put(SourceConfig.URL, "https://ch.example.com:8443");
        props.put(SourceConfig.DATABASE, "shop");
        props.put(SourceConfig.TABLE, "orders");
        for (int i = 0; i < keyValues.length; i += 2) {
            props.put(keyValues[i], keyValues[i + 1]);
        }
        return new SourceConfig(props);
    }

    private static ReadRow row() {
        return new ReadRow(
                RowId.of("202610", 7, 42),
                "202610_7_7_0",
                Arrays.asList(new java.math.BigInteger("5"), "acme", null));
    }

    private static SourceRecord build(RecordBuilder builder) {
        return builder.build(row(), PARTITION, OFFSET, 1_700_000_000_123L);
    }

    @Test
    void valueIsAStructOfEveryColumn() {
        SourceRecord record = build(builder(config(), SHAPE));
        Struct value = (Struct) record.value();
        value.validate();
        assertEquals(
                List.of("id", "tenant", "note"),
                record.valueSchema().fields().stream()
                        .map(Field::name)
                        .collect(java.util.stream.Collectors.toList()));
        assertEquals(new java.math.BigDecimal(5), value.get("id"));
        assertEquals("acme", value.get("tenant"));
        assertNull(value.get("note"));
        assertEquals("shop.orders", record.topic());
        assertSame(PARTITION, record.sourcePartition());
        assertSame(OFFSET, record.sourceOffset());
    }

    // the reader converts a row as it streams in; its offsets come once the unit is read whole
    @Test
    void aRowConvertedBeforeItsOffsetsAreKnownMakesTheSameRecord() {
        RecordBuilder builder = builder(config(), SHAPE);
        SourceRecord built = build(builder);
        SourceRecord later = builder.convert(row()).toRecord(PARTITION, OFFSET, 1_700_000_000_123L);
        assertEquals(built, later);
        assertSame(PARTITION, later.sourcePartition());
        assertSame(OFFSET, later.sourceOffset());
    }

    @Test
    void valueCountThatDoesntMatchTheShapeIsRefused() {
        RecordBuilder builder = builder(config(), SHAPE);
        ReadRow extra =
                new ReadRow(
                        RowId.of("202610", 7, 42),
                        "202610_7_7_0",
                        Arrays.asList(new java.math.BigInteger("5"), "acme", null, "surplus"));
        IllegalStateException e =
                assertThrows(
                        IllegalStateException.class,
                        () -> builder.build(extra, PARTITION, OFFSET, 0L));
        assertTrue(e.getMessage().contains("4 values for 3 columns"), e.getMessage());
    }

    @Test
    void conversionErrorsNameTheRow() {
        RecordBuilder builder = builder(config(), SHAPE);
        ReadRow bad =
                new ReadRow(
                        RowId.of("202610", 7, 42),
                        "202610_7_7_0",
                        Arrays.asList(new java.math.BigInteger("5"), null, null));
        org.apache.kafka.connect.errors.DataException e =
                assertThrows(
                        org.apache.kafka.connect.errors.DataException.class,
                        () -> builder.build(bad, PARTITION, OFFSET, 0L));
        assertTrue(e.getMessage().contains("row 202610:7:42"), e.getMessage());
        assertTrue(e.getMessage().contains("column tenant"), e.getMessage());
    }

    @Test
    void keyIsNullWithoutKeyColumns() {
        SourceRecord record = build(builder(config(), SHAPE));
        assertNull(record.key());
        assertNull(record.keySchema());
    }

    @Test
    void keyIsAStructOfTheDeclaredColumnsInOrder() {
        RecordBuilder builder =
                builder(config(SourceConfig.RECORD_KEY_COLUMNS, "tenant,id"), SHAPE);
        SourceRecord record = build(builder);
        Struct key = (Struct) record.key();
        key.validate();
        assertEquals("tenant", record.keySchema().fields().get(0).name());
        assertEquals("acme", key.get("tenant"));
        assertEquals(new java.math.BigDecimal(5), key.get("id"));
        assertEquals("shop.orders.Key", record.keySchema().name());
    }

    @Test
    void unknownKeyColumnIsRefused() {
        ConfigException e =
                assertThrows(
                        ConfigException.class,
                        () -> builder(config(SourceConfig.RECORD_KEY_COLUMNS, "nope"), SHAPE));
        assertTrue(e.getMessage().contains("nope"), e.getMessage());
        assertThrows(
                ConfigException.class,
                () -> builder(config(SourceConfig.RECORD_KEY_COLUMNS, "total"), SHAPE));
    }

    @Test
    void headersCarryIdentityInsertAndEpoch() {
        SourceRecord record = build(builder(config(SourceConfig.EPOCH, "3"), SHAPE));
        assertEquals("202610:7:42", record.headers().lastWithName(RecordBuilder.ID_HEADER).value());
        assertEquals("c", record.headers().lastWithName(RecordBuilder.OP_HEADER).value());
        assertEquals("3", record.headers().lastWithName(RecordBuilder.EPOCH_HEADER).value());
        assertEquals(3, record.headers().size());
    }

    @Test
    void timestampIsTheReadTime() {
        assertEquals(1_700_000_000_123L, build(builder(config(), SHAPE)).timestamp());
    }

    @Test
    void partitionIsLeftToKafka() {
        assertNull(build(builder(config(), SHAPE)).kafkaPartition());
    }

    @Test
    void schemaNamesUseThePrefixDatabaseAndTable() {
        assertEquals("shop.orders.Value", builder(config(), SHAPE).valueSchema().name());
        RecordBuilder prefixed =
                builder(
                        config(SourceConfig.TOPIC_PREFIX, "ch", SourceConfig.TOPIC, "custom"),
                        SHAPE);
        assertEquals("ch.shop.orders.Value", prefixed.valueSchema().name());
        assertEquals("custom", build(prefixed).topic());
    }

    @Test
    void schemaIsSharedAcrossRecords() {
        RecordBuilder builder = builder(config(SourceConfig.RECORD_KEY_COLUMNS, "id"), SHAPE);
        assertSame(build(builder).valueSchema(), build(builder).valueSchema());
        assertSame(builder.valueSchema(), build(builder).valueSchema());
        assertSame(builder.keySchema(), build(builder).keySchema());
    }
}
