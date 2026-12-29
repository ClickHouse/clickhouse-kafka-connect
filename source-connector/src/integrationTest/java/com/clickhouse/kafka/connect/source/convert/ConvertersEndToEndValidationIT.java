package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.eos.ConnectStack;
import com.clickhouse.kafka.connect.source.connect.eos.Validation;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Gate G-F's converters, end to end: the 61-column table of {@link ConverterRoundTripIT}, each
 * converter's exact columns only (the connector refuses the others at start), copied {@value
 * #COPIES} times, sent by a Connect worker in exactly-once mode with a Schema Registry on its
 * network. A test consumer reads the topic read committed, decodes each value with the same
 * converter, and finds every row once with every value as the connector built it from the row.
 */
@Tag(Validation.TAG)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConvertersEndToEndValidationIT {

    private static final int COPIES = 10_000;
    private static final String DATABASE = "converters_e2e";
    private static final String EDGE_ROWS = DATABASE + ".edges";
    private static final String TABLE_SETTINGS =
            " ENGINE = MergeTree ORDER BY id"
                    + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(10);

    private ConnectStack stack;
    private ClickHouseConnection clickhouse;

    @BeforeAll
    void startStack() {
        stack = new ConnectStack(Validation.stackOptions().withSchemaRegistry());
        clickhouse = stack.clickhouseFromHost();
        clickhouse.execute("CREATE DATABASE " + DATABASE);
        clickhouse.execute(
                "CREATE TABLE "
                        + EDGE_ROWS
                        + " ("
                        + ConverterRoundTripIT.COLUMNS
                        + ")"
                        + TABLE_SETTINGS);
        clickhouse.execute(
                "INSERT INTO "
                        + EDGE_ROWS
                        + " VALUES "
                        + String.join(", ", ConverterRoundTripIT.ROWS));
    }

    @AfterAll
    void stopStack() {
        if (clickhouse != null) {
            clickhouse.close();
        }
        if (stack != null) {
            stack.close();
        }
    }

    @ParameterizedTest
    @EnumSource(ValueConverter.class)
    void everyRowArrivesOnceWithEveryValueAsBuilt(ValueConverter converter) {
        long started = System.nanoTime();
        String table = converter.name().toLowerCase(Locale.ROOT);
        String topic = "converters-" + table;
        // the columns the connector refuses to start with for this converter
        Set<String> refused = new TreeSet<>(ConverterRoundTripIT.valueLosses(converter, false));
        refused.addAll(ConverterRoundTripIT.recordLosses(converter, false));
        createTable(table, refused);
        Map<String, String> props = stack.connectorProps(DATABASE, table);
        props.putAll(converter.connectorProps(stack.registryUrlInNetwork()));
        props.put("topic", topic);
        props.put("mode", "snapshot");
        props.put("tasks.max", "2");
        props.put("reader.threads", "4");
        props.put("max.rows.per.transaction", "5000");
        stack.put("/connectors/" + topic + "/config", props);

        Map<String, Struct> expected = expectedValues(table);
        Map<String, List<SchemaAndValue>> sent =
                awaitTopic(topic, expected.size(), converter.create(stack.registryUrlFromHost()));
        Set<String> labelsAllowedLost = ConverterRoundTripIT.labelLosses(converter, false);
        Map<String, String> differences = new TreeMap<>();
        long missing = 0;
        long duplicated = 0;
        for (Map.Entry<String, Struct> row : expected.entrySet()) {
            List<SchemaAndValue> copies = sent.getOrDefault(row.getKey(), List.of());
            missing += copies.isEmpty() ? 1 : 0;
            duplicated += copies.size() > 1 ? 1 : 0;
            if (!copies.isEmpty()) {
                compareValues(row.getKey(), row.getValue(), copies.get(0), labelsAllowedLost)
                        .forEach(differences::putIfAbsent);
            }
        }
        long extra = sent.keySet().stream().filter(id -> !expected.containsKey(id)).count();
        long records = sent.values().stream().mapToLong(List::size).sum();
        System.out.printf(
                "VALIDATION converter %s: %d rows, %d records, missing %d, duplicated %d,"
                        + " extra %d, %d columns with a different value, %.1f s%n",
                converter,
                expected.size(),
                records,
                missing,
                duplicated,
                extra,
                differences.size(),
                (System.nanoTime() - started) / 1e9);
        stack.delete("/connectors/" + topic);
        assertEquals(0, missing + duplicated + extra, "missing, duplicated or extra rows");
        assertTrue(differences.isEmpty(), "values not as built: " + differences);
    }

    // the edge rows' table without the converter's lossy columns, the rows copied with new ids
    private void createTable(String table, Set<String> lossyColumns) {
        List<String> definitions = new ArrayList<>();
        List<String> selected = new ArrayList<>();
        for (GenericRecord column : clickhouse.query("DESCRIBE TABLE " + EDGE_ROWS, Map.of())) {
            String name = column.getString("name");
            if (!lossyColumns.contains(name)) {
                definitions.add("`" + name + "` " + column.getString("type"));
                selected.add(
                        name.equals("id") ? "toInt32(id + 10 * copy.number)" : "`" + name + "`");
            }
        }
        String qualified = DATABASE + "." + table;
        clickhouse.execute(
                "CREATE TABLE "
                        + qualified
                        + " ("
                        + String.join(", ", definitions)
                        + ")"
                        + TABLE_SETTINGS);
        clickhouse.execute(
                "INSERT INTO "
                        + qualified
                        + " SELECT "
                        + String.join(", ", selected)
                        + " FROM "
                        + EDGE_ROWS
                        + ", numbers("
                        + COPIES
                        + ") AS copy");
    }

    // the connector's own records for every row, read in this JVM, by row identity
    private Map<String, Struct> expectedValues(String table) {
        Map<String, String> props = stack.connectorProps(DATABASE, table);
        props.put(SourceConfig.URL, stack.clickhouseUrlFromHost());
        props.remove("value.converter");
        Map<String, Struct> values = new HashMap<>();
        for (SourceRecord record : ConverterRoundTripIT.records(props)) {
            Header id = record.headers().lastWithName(RecordBuilder.ID_HEADER);
            values.put(id.value().toString(), (Struct) record.value());
        }
        return values;
    }

    // every committed record, decoded, by row identity
    private Map<String, List<SchemaAndValue>> awaitTopic(
            String topic, int rows, Converter converter) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.bootstrapServersFromHost());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        Map<String, List<SchemaAndValue>> sent = new HashMap<>();
        long[] records = new long[1];
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            ConnectStack.await(
                    COPY_TIMEOUT,
                    () -> consumer.listTopics(Duration.ofSeconds(10)).containsKey(topic),
                    "topic " + topic);
            List<TopicPartition> partitions =
                    consumer.partitionsFor(topic, Duration.ofSeconds(30)).stream()
                            .map(p -> new TopicPartition(topic, p.partition()))
                            .collect(Collectors.toList());
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.nanoTime() + COPY_TIMEOUT.toNanos();
            // past the row count, one more quiet poll shows anything still in flight
            int quietPolls = 0;
            while (quietPolls < 3 && System.nanoTime() < deadline) {
                requireNoFailedTask(topic);
                int polled = 0;
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    String id =
                            new String(
                                    record.headers().lastHeader(RecordBuilder.ID_HEADER).value(),
                                    StandardCharsets.UTF_8);
                    sent.computeIfAbsent(id, k -> new ArrayList<>(1))
                            .add(converter.toConnectData(topic, record.value()));
                    polled++;
                }
                records[0] += polled;
                quietPolls = records[0] >= rows && polled == 0 ? quietPolls + 1 : 0;
            }
        }
        return sent;
    }

    // a task that fails to convert would otherwise show only as a timeout
    private void requireNoFailedTask(String connector) {
        for (JsonNode task : stack.get("/connectors/" + connector + "/status").path("tasks")) {
            if ("FAILED".equals(task.path("state").asText())) {
                throw new AssertionError("task failed: " + task.path("trace").asText());
            }
        }
    }

    // column -> its first difference, for one row; a label the converter is known to drop is fine
    private static Map<String, String> compareValues(
            String id, Struct built, SchemaAndValue back, Set<String> labelsAllowedLost) {
        Map<String, String> differences = new TreeMap<>();
        for (Field field : built.schema().fields()) {
            Object actual;
            org.apache.kafka.connect.data.Schema actualSchema = null;
            if (back.schema() == null) {
                actual = ((Map<?, ?>) back.value()).get(field.name());
            } else if (back.schema().field(field.name()) == null) {
                differences.put(field.name(), id + ": the field didn't come back");
                continue;
            } else {
                actualSchema = back.schema().field(field.name()).schema();
                actual = ((Struct) back.value()).get(field.name());
            }
            ConnectValues.Comparison comparison =
                    ConnectValues.compare(field.schema(), built.get(field), actualSchema, actual);
            comparison.value().ifPresent(d -> differences.put(field.name(), id + " " + d));
            if (!labelsAllowedLost.contains(field.name())) {
                comparison
                        .label()
                        .ifPresent(d -> differences.put(field.name(), id + " label " + d));
            }
        }
        return differences;
    }
}
