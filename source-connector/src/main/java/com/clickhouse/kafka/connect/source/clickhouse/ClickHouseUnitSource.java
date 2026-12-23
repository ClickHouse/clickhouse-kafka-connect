package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.ConvertedRead;
import com.clickhouse.kafka.connect.source.model.PartName;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ReaderColumns;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.port.ReadGuard;
import com.clickhouse.kafka.connect.source.model.port.UnitSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Reads units from ClickHouse. Each row is checked, and converted when asked, as it streams in;
 * rows are returned only when the stream ends cleanly, so a read cut off halfway is never used.
 */
public final class ClickHouseUnitSource implements UnitSource {

    // SharedMergeTree: read from one consistent snapshot of the parts (ClickHouse Cloud).
    private static final String SHARED_SNAPSHOT = "enable_shared_storage_snapshot_in_query";

    private final ClickHouseConnection connection;
    private final UnitQuery query;
    private final List<String> columns;
    private final Map<String, String> serverSettings;
    private final ReadGuard guard;

    private ClickHouseUnitSource(
            ClickHouseConnection connection,
            UnitQuery query,
            Map<String, String> serverSettings,
            ReadGuard guard) {
        this.connection = connection;
        this.query = query;
        this.columns = query.columnNames();
        this.serverSettings = serverSettings;
        this.guard = guard;
    }

    /**
     * Reads units of the configured table, returning the columns of {@code shape}. {@code guard}
     * checks each unit before its query is built, and its result as it streams.
     */
    public static ClickHouseUnitSource open(
            ClickHouseConnection connection,
            SourceConfig config,
            ReadShape shape,
            TableInfo table,
            ReadGuard guard) {
        UnitQuery query =
                UnitQuery.of(
                        config.database(), config.table(), shape, table.sortingKeyExpressions());
        Map<String, String> settings =
                knowsSetting(connection, SHARED_SNAPSHOT) ? Map.of(SHARED_SNAPSHOT, "1") : Map.of();
        return new ClickHouseUnitSource(
                connection, query, settings, Objects.requireNonNull(guard, "guard"));
    }

    @Override
    public ReadResult read(ReadUnit unit) {
        ConvertedRead<ReadRow> read = read(unit, row -> row);
        return new ReadResult(read.rows(), read.missing());
    }

    // each row is converted as it comes in, so a unit's rows are held once, converted
    @Override
    public <T> ConvertedRead<T> read(ReadUnit unit, Function<ReadRow, T> convert) {
        guard.unit(unit);
        UnitQuery.Statement statement = query.statement(unit);
        List<T> rows = new ArrayList<>();
        // the parts the answering server had when the query started, from markers and rows
        Map<String, PartName> parts = new HashMap<>();
        RowCheck check = new RowCheck(unit);
        connection.stream(
                statement.sql(),
                statement.params(),
                serverSettings,
                reader -> {
                    guard.header(query.header(reader.getSchema().getColumns()));
                    Positions at = new Positions(reader.getSchema(), columns);
                    while (reader.hasNext()) {
                        reader.next();
                        String name = reader.readValue(at.part);
                        PartName part = parts.get(name);
                        if (part == null) {
                            part = part(name);
                            parts.put(name, part);
                        }
                        if (reader.getLong(at.isData) != 0) {
                            ReadRow row = row(reader, at, name);
                            guard.row(check.at(row, part));
                            rows.add(convert.apply(row));
                        }
                    }
                    return null;
                });
        return new ConvertedRead<>(rows, ReadResult.missing(unit, parts.values()));
    }

    private PartName part(String name) {
        guard.part(name);
        return PartName.parse(name);
    }

    private ReadRow row(ClickHouseBinaryFormatReader reader, Positions at, String part) {
        List<Object> values = new ArrayList<>(at.columns.length);
        for (int column : at.columns) {
            values.add(plain(reader.readValue(column)));
        }
        RowId id =
                RowId.of(
                        reader.readValue(at.partition),
                        reader.getLong(at.block),
                        reader.getLong(at.offset));
        return new ReadRow(id, part, values);
    }

    /** Where each column is in the result, looked up once per read instead of once per value. */
    private static final class Positions {
        final int[] columns;
        final int partition;
        final int block;
        final int offset;
        final int part;
        final int isData;

        Positions(TableSchema schema, List<String> names) {
            this.columns = names.stream().mapToInt(schema::nameToColumnIndex).toArray();
            this.partition = schema.nameToColumnIndex(ReaderColumns.PARTITION);
            this.block = schema.nameToColumnIndex(ReaderColumns.BLOCK);
            this.offset = schema.nameToColumnIndex(ReaderColumns.OFFSET);
            this.part = schema.nameToColumnIndex(ReaderColumns.PART);
            this.isData = schema.nameToColumnIndex(ReaderColumns.IS_DATA);
        }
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

    private static boolean knowsSetting(ClickHouseConnection connection, String setting) {
        return !connection.query(MetadataSql.SETTING_EXISTS, Map.of("name", setting)).isEmpty();
    }
}
