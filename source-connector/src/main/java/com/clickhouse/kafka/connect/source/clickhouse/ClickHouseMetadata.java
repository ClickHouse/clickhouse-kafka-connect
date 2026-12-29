package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Reads the source table's metadata from ClickHouse's system tables. */
public final class ClickHouseMetadata implements MetadataSource {

    private static final Pattern SETTINGS = Pattern.compile("\\bSETTINGS\\b(.*)$");

    private final ClickHouseConnection connection;
    private final String name;
    private final Map<String, Object> table;

    public ClickHouseMetadata(ClickHouseConnection connection, SourceConfig config) {
        this.connection = connection;
        this.name = config.database() + "." + config.table();
        this.table = Map.of("db", config.database(), "table", config.table());
    }

    /** At most five queries: table, database, setting defaults if needed, columns, parts. */
    @Override
    public TableSnapshot snapshot() {
        Optional<TableInfo> info = tableInfo();
        if (info.isEmpty()) {
            return TableSnapshot.missing(name);
        }
        String databaseEngine = databaseEngine();
        List<Column> columns = rows(MetadataSql.COLUMNS, table, ClickHouseMetadata::column);
        // no row when a profile sets empty_result_for_aggregation_by_empty_set and there are no
        // parts
        Optional<GenericRecord> parts =
                connection.query(MetadataSql.PARTS_COLUMNS, table).stream().findFirst();
        return TableSnapshot.of(
                name,
                info.get(),
                databaseEngine,
                blockSettings(info.get().engineFull()),
                columns,
                strings(parts, "legacy"),
                strings(parts, "missing"));
    }

    /** At most three queries: table, database, setting defaults if needed. */
    @Override
    public TableSnapshot eligibility() {
        Optional<TableInfo> info = tableInfo();
        if (info.isEmpty()) {
            return TableSnapshot.missing(name);
        }
        return TableSnapshot.of(
                name,
                info.get(),
                databaseEngine(),
                blockSettings(info.get().engineFull()),
                List.of(),
                Set.of(),
                Set.of());
    }

    private Optional<TableInfo> tableInfo() {
        return rows(MetadataSql.TABLE, table, ClickHouseMetadata::tableInfo).stream().findFirst();
    }

    private String databaseEngine() {
        return rows(MetadataSql.DATABASE_ENGINE, table, r -> r.getString("engine")).stream()
                .findFirst()
                .orElse("");
    }

    @Override
    public List<Part> activeParts() {
        return rows(MetadataSql.ACTIVE_PARTS, table, ClickHouseMetadata::part);
    }

    @Override
    public long rowsInBlock(String partition, long block) {
        Map<String, Object> params = new HashMap<>(table);
        params.put("partition", partition);
        params.put("block", block);
        return connection.query(MetadataSql.ROWS_IN_BLOCK, params).get(0).getLong("n");
    }

    @Override
    public List<List<String>> sortKey() {
        return rows(MetadataSql.INDEX_COLUMNS_DESCRIBED, table, r -> r).stream()
                .filter(r -> !MetadataSql.INDEX_COLUMNS.contains(r.getString("name")))
                .map(r -> List.of(r.getString("name"), r.getString("type")))
                .collect(Collectors.toUnmodifiableList());
    }

    @Override
    public List<Mark> marks(Collection<Part> parts, int keyColumnCount) {
        List<List<String>> keyColumns = sortKey().subList(0, keyColumnCount);
        StringBuilder sql = new StringBuilder(MetadataSql.MARKS_SELECT);
        StringBuilder order = new StringBuilder();
        List<KeyColumnType> types = new ArrayList<>();
        for (int i = 0; i < keyColumns.size(); i++) {
            String column = ParsedColumn.quote(keyColumns.get(i).get(0));
            KeyColumnType type = KeyColumnType.of(keyColumns.get(i).get(1));
            sql.append(MetadataSql.markKey(i, column, type));
            order.append(column).append(", ");
            types.add(type);
        }
        sql.append(MetadataSql.MARKS_FROM).append(order).append(MetadataSql.MARKS_ORDER_END);
        Map<String, Object> params = new HashMap<>(table);
        params.put(
                "parts", parts.stream().map(Part::name).collect(Collectors.toUnmodifiableList()));
        return rows(sql.toString(), params, r -> mark(r, types));
    }

    private static Mark mark(GenericRecord r, List<KeyColumnType> types) {
        List<String> cut = new ArrayList<>(types.size());
        for (int i = 0; i < types.size(); i++) {
            Optional<String> literal =
                    r.getLong(MetadataSql.noValue(i)) != 0
                            ? Optional.empty()
                            : KeyLiterals.of(types.get(i), r.getString(MetadataSql.keyValue(i)));
            if (literal.isEmpty()) {
                return new Mark(r.getString("part_name"), r.getLong("rows"), Optional.empty());
            }
            cut.add(literal.get());
        }
        return new Mark(r.getString("part_name"), r.getLong("rows"), Optional.of(cut));
    }

    // The table's own value, else the server default (one query for every setting it doesn't set).
    private Map<String, String> blockSettings(String engineFull) {
        Map<String, String> settings = new HashMap<>();
        List<String> defaulted = new ArrayList<>();
        for (String setting : BLOCK_SETTINGS) {
            settingIn(engineFull, setting)
                    .ifPresentOrElse(v -> settings.put(setting, v), () -> defaulted.add(setting));
        }
        if (!defaulted.isEmpty()) {
            rows(MetadataSql.SETTING_DEFAULTS, Map.of("names", defaulted), r -> r)
                    .forEach(r -> settings.put(r.getString("name"), r.getString("value")));
        }
        return settings;
    }

    // engine_full ends with "SETTINGS a = 1, b = 0"
    static Optional<String> settingIn(String engineFull, String name) {
        Matcher settings = SETTINGS.matcher(engineFull);
        if (!settings.find()) {
            return Optional.empty();
        }
        Matcher value =
                Pattern.compile("\\b" + Pattern.quote(name) + "\\s*=\\s*'?([^,']*)'?")
                        .matcher(settings.group(1));
        return value.find() ? Optional.of(value.group(1).trim()) : Optional.empty();
    }

    private static Set<String> strings(Optional<GenericRecord> row, String column) {
        return row.map(r -> new HashSet<>(Arrays.asList(r.getStringArray(column))))
                .orElseGet(HashSet::new);
    }

    private <T> List<T> rows(
            String sql, Map<String, Object> params, Function<GenericRecord, T> mapper) {
        return connection.query(sql, params).stream().map(mapper).collect(Collectors.toList());
    }

    private static TableInfo tableInfo(GenericRecord r) {
        return new TableInfo(
                r.getString("engine"),
                r.getString("engine_full"),
                r.getString("sorting_key"),
                r.getString("uuid"));
    }

    private static Column column(GenericRecord r) {
        return new Column(
                r.getString("name"),
                r.getString("type"),
                r.getString("default_kind"),
                r.getString("default_expression"),
                r.getInteger("in_sorting_key") == 1);
    }

    private static Part part(GenericRecord r) {
        return new Part(
                r.getString("name"),
                r.getString("partition_id"),
                r.getLong("min_block_number"),
                r.getLong("max_block_number"),
                r.getLong("level"),
                r.getLong("rows"),
                r.getString("hash_of_all_files"));
    }
}
