package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.ArrayList;
import java.util.Arrays;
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
        Optional<TableInfo> info =
                rows(MetadataSql.TABLE, table, ClickHouseMetadata::tableInfo).stream().findFirst();
        if (info.isEmpty()) {
            return TableSnapshot.missing(name);
        }
        String databaseEngine =
                rows(MetadataSql.DATABASE_ENGINE, table, r -> r.getString("engine")).stream()
                        .findFirst()
                        .orElse("");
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

    @Override
    public List<Part> activeParts() {
        return rows(MetadataSql.ACTIVE_PARTS, table, ClickHouseMetadata::part);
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
