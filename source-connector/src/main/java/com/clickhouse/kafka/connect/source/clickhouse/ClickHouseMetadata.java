package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Reads the source table's metadata from ClickHouse's system tables. */
public final class ClickHouseMetadata implements MetadataSource {

    private static final Pattern SETTINGS = Pattern.compile("\\bSETTINGS\\b(.*)$");

    private final ClickHouseConnection connection;
    private final Map<String, Object> table;

    public ClickHouseMetadata(ClickHouseConnection connection, SourceConfig config) {
        this.connection = connection;
        this.table = Map.of("db", config.database(), "table", config.table());
    }

    @Override
    public Optional<TableInfo> table() {
        return connection
                .query(
                        "SELECT engine, engine_full, sorting_key, toString(uuid) AS uuid"
                                + " FROM system.tables"
                                + " WHERE database = {db:String} AND name = {table:String}",
                        table)
                .stream()
                .findFirst()
                .map(
                        r ->
                                new TableInfo(
                                        r.getString("engine"),
                                        r.getString("engine_full"),
                                        r.getString("sorting_key"),
                                        r.getString("uuid")));
    }

    @Override
    public String databaseEngine() {
        return connection
                .query("SELECT engine FROM system.databases WHERE name = {db:String}", table)
                .get(0)
                .getString("engine");
    }

    @Override
    public List<Column> columns() {
        return connection
                .query(
                        "SELECT name, type, default_kind, default_expression,"
                                + " toUInt8(is_in_sorting_key) AS in_sorting_key FROM system.columns"
                                + " WHERE database = {db:String} AND table = {table:String}"
                                + " ORDER BY position",
                        table)
                .stream()
                .map(
                        r ->
                                new Column(
                                        r.getString("name"),
                                        r.getString("type"),
                                        r.getString("default_kind"),
                                        r.getString("default_expression"),
                                        r.getInteger("in_sorting_key") == 1))
                .collect(Collectors.toList());
    }

    @Override
    public List<Part> activeParts() {
        return connection
                .query(
                        "SELECT name, partition_id, min_block_number, max_block_number,"
                                + " toInt64(level) AS level, toInt64(rows) AS rows,"
                                + " hash_of_all_files FROM system.parts"
                                + " WHERE database = {db:String} AND table = {table:String}"
                                + " AND active ORDER BY partition_id, min_block_number",
                        table)
                .stream()
                .map(ClickHouseMetadata::part)
                .collect(Collectors.toList());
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

    @Override
    public Optional<String> mergeTreeSetting(String name) {
        Optional<String> own = table().flatMap(t -> settingIn(t.engineFull(), name));
        if (own.isPresent()) {
            return own;
        }
        return connection
                .query(
                        "SELECT value FROM system.merge_tree_settings WHERE name = {name:String}",
                        Map.of("name", name))
                .stream()
                .findFirst()
                .map(r -> r.getString("value"));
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

    @Override
    public Set<String> partsWithoutBlockColumns() {
        // one query: a merge between two reads would make a new part look legacy
        return connection
                .query(
                        "SELECT part_name FROM system.parts_columns"
                                + " WHERE database = {db:String} AND table = {table:String}"
                                + " AND active AND level > 0 GROUP BY part_name"
                                + " HAVING countIf(column IN ('_block_number', '_block_offset')) < 2",
                        table)
                .stream()
                .map(r -> r.getString("part_name"))
                .collect(Collectors.toSet());
    }

    @Override
    public Set<String> columnsMissingFromSomeParts() {
        // one query, so a merge can't change the parts between two reads
        return connection
                .query(
                        "SELECT column FROM system.parts_columns"
                                + " WHERE database = {db:String} AND table = {table:String} AND active"
                                + " GROUP BY column HAVING uniqExact(name) < ("
                                + "SELECT uniqExact(name) FROM system.parts_columns"
                                + " WHERE database = {db:String} AND table = {table:String} AND active)",
                        table)
                .stream()
                .map(r -> r.getString("column"))
                .collect(Collectors.toSet());
    }
}
