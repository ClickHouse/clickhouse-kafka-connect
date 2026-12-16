package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.ReadChecks;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ReaderColumns;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reads units from ClickHouse. Rows are collected until the stream ends cleanly; only then are they
 * checked and returned, so a read cut off halfway is never used.
 */
public final class ClickHouseUnitSource implements UnitSource {

    // SharedMergeTree: read from one consistent snapshot of the parts (ClickHouse Cloud).
    private static final String SHARED_SNAPSHOT = "enable_shared_storage_snapshot_in_query";

    private final ClickHouseConnection connection;
    private final UnitQuery query;
    private final List<String> columns;
    private final Map<String, String> serverSettings;

    private ClickHouseUnitSource(
            ClickHouseConnection connection, UnitQuery query, Map<String, String> serverSettings) {
        this.connection = connection;
        this.query = query;
        this.columns = query.columnNames();
        this.serverSettings = serverSettings;
    }

    /** Reads units of the configured table, returning the columns of {@code shape}. */
    public static ClickHouseUnitSource open(
            ClickHouseConnection connection,
            SourceConfig config,
            ReadShape shape,
            TableInfo table) {
        UnitQuery query =
                UnitQuery.of(
                        config.database(), config.table(), shape, table.sortingKeyExpressions());
        Map<String, String> settings =
                knowsSetting(connection, SHARED_SNAPSHOT) ? Map.of(SHARED_SNAPSHOT, "1") : Map.of();
        return new ClickHouseUnitSource(connection, query, settings);
    }

    @Override
    public ReadResult read(ReadUnit unit) {
        UnitQuery.Statement statement = query.statement(unit);
        List<ReadRow> rows = new ArrayList<>();
        Set<String> presentParts = new HashSet<>();
        connection.stream(
                statement.sql(),
                statement.params(),
                serverSettings,
                reader -> {
                    query.requireTypesAsAtTaskStart(reader.getSchema().getColumns());
                    while (reader.hasNext()) {
                        reader.next();
                        String part = reader.readValue(ReaderColumns.PART);
                        if (number(reader, ReaderColumns.IS_DATA) == 0) {
                            presentParts.add(part);
                        } else {
                            rows.add(row(reader, part));
                        }
                    }
                    return null;
                });
        return ReadChecks.check(unit, rows, presentParts);
    }

    private ReadRow row(ClickHouseBinaryFormatReader reader, String part) {
        List<Object> values = new ArrayList<>(columns.size());
        for (String column : columns) {
            values.add(plain(reader.readValue(column)));
        }
        RowId id =
                RowId.of(
                        reader.readValue(ReaderColumns.PARTITION),
                        number(reader, ReaderColumns.BLOCK),
                        number(reader, ReaderColumns.OFFSET));
        return new ReadRow(id, part, values);
    }

    // Client-v2's own holders become plain Java values: an Array as a List, an Enum as its name.
    // Tuples (Object[]), Geo values (double[]…) and scalars are already plain.
    private static Object plain(Object value) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return plain(((BinaryStreamReader.ArrayValue) value).asList());
        }
        if (value instanceof BinaryStreamReader.EnumValue) {
            return ((BinaryStreamReader.EnumValue) value).name;
        }
        if (value instanceof List) {
            List<Object> out = new ArrayList<>();
            for (Object item : (List<?>) value) {
                out.add(plain(item));
            }
            return out;
        }
        if (value instanceof Object[]) {
            Object[] items = (Object[]) value;
            Object[] out = new Object[items.length];
            for (int i = 0; i < items.length; i++) {
                out[i] = plain(items[i]);
            }
            return out;
        }
        return value;
    }

    // UInt64 and UInt8 come back as BigInteger and Short
    private static long number(ClickHouseBinaryFormatReader reader, String column) {
        return ((Number) reader.readValue(column)).longValue();
    }

    private static boolean knowsSetting(ClickHouseConnection connection, String setting) {
        return !connection
                .query(
                        "SELECT 1 FROM system.settings WHERE name = {name:String}",
                        Map.of("name", setting))
                .isEmpty();
    }
}
