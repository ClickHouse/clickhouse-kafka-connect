package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Avro writes a Map whose keys aren't text as a list of records that all have one name ({@code
 * io.confluent.connect.avro.MapEntry}). So a record holding two such Maps of different types can't
 * be written at all: the converter fails at the first record and the task with it. The connector
 * refuses such a table at start, naming the column and the fix; one kind of them, or {@code
 * map.mode=entries}, is written exactly.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AvroMapEntriesIT {

    private static final String CAPABILITY = "column.converter-capability";

    private ClickHouseConnection connection;
    private String database;

    @BeforeAll
    void createTables() throws InterruptedException {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
        table("two_kinds", "m_i Map(Int32, String), m_s Map(String, Int32), m_d Map(Date, String)");
        table("one_kind", "m_i Map(Int32, String), m_j Map(Int32, String)");
        // a part counts as present once it's older than a second (second resolution)
        Thread.sleep(2_100);
    }

    private void table(String name, String maps) {
        connection.execute(
                "CREATE TABLE "
                        + database
                        + "."
                        + name
                        + " (id Int32, "
                        + maps
                        + ") ENGINE = MergeTree ORDER BY id"
                        + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1");
        String values =
                maps.contains("m_d")
                        ? "map(1, 'a'), map('b', 2), map('2024-02-29', 'c')"
                        : "map(1, 'a'), map(2, 'b')";
        connection.execute("INSERT INTO " + database + "." + name + " VALUES (1, " + values + ")");
    }

    @AfterAll
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    @Test
    void twoKindsOfMapsWithKeysThatArentTextCantBeWrittenSoTheLaterOneIsRefused() {
        assertThrows(DataException.class, () -> writeOneRecord("two_kinds", Map.of()));
        assertEquals(Set.of("m_d"), refusedAtStart("two_kinds", Map.of()));
    }

    @Test
    void oneKindOfThemIsWrittenAndNotRefused() {
        writeOneRecord("one_kind", Map.of());
        assertEquals(Set.of(), refusedAtStart("one_kind", Map.of()));
    }

    @Test
    void asEntriesBothKindsAreWrittenAndNotRefused() {
        Map<String, String> entries = Map.of(SourceConfig.MAP_MODE, "entries");
        writeOneRecord("two_kinds", entries);
        assertEquals(Set.of(), refusedAtStart("two_kinds", entries));
    }

    // the whole record, as the worker hands it to the converter
    private void writeOneRecord(String table, Map<String, String> modes) {
        Map<String, String> props = ClickHouseServer.props(database, table);
        props.remove(ClickHouseServer.VALUE_CONVERTER);
        props.putAll(modes);
        List<SourceRecord> records = ConverterRoundTripIT.records(props);
        Converter avro = ValueConverter.AVRO.create();
        for (SourceRecord record : records) {
            avro.fromConnectData("avro-maps-" + table, record.valueSchema(), record.value());
        }
    }

    private Set<String> refusedAtStart(String table, Map<String, String> modes) {
        Map<String, String> props = ClickHouseServer.props(database, table);
        props.putAll(modes);
        props.putAll(ValueConverter.AVRO.connectorProps());
        SourceConfig config = new SourceConfig(props);
        RecordFormat format = RecordFormat.of(ConnectorFactory.converters(config), config);
        return new Checkpoints(Validators.builtIn())
                        .table(new ClickHouseMetadata(connection, config).snapshot(), format)
                        .violations()
                        .stream()
                        .filter(v -> v.ruleId().equals(CAPABILITY))
                        .map(
                                v ->
                                        v.message()
                                                .substring(
                                                        "column ".length(),
                                                        v.message().indexOf(" (")))
                        .collect(Collectors.toCollection(TreeSet::new));
    }
}
