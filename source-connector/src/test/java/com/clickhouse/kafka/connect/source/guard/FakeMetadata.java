package com.clickhouse.kafka.connect.source.guard;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** An eligible MergeTree table, changed per test. */
final class FakeMetadata implements MetadataSource {

    TableInfo table = new TableInfo("MergeTree", "MergeTree ORDER BY id", "id", "u1");
    String databaseEngine = "Atomic";
    final List<Column> columns = new ArrayList<>(List.of(new Column("id", "UInt64", "", "", true)));
    final Map<String, String> settings =
            new HashMap<>(
                    Map.of("enable_block_number_column", "1", "enable_block_offset_column", "1"));
    final Set<String> legacyParts = new HashSet<>();
    final Set<String> columnsMissingFromSomeParts = new HashSet<>();

    @Override
    public Optional<TableInfo> table() {
        return Optional.ofNullable(table);
    }

    @Override
    public String databaseEngine() {
        return databaseEngine;
    }

    @Override
    public List<Column> columns() {
        return columns;
    }

    @Override
    public List<Part> activeParts() {
        return List.of();
    }

    @Override
    public Optional<String> mergeTreeSetting(String name) {
        return Optional.ofNullable(settings.get(name));
    }

    @Override
    public Set<String> partsWithoutBlockColumns() {
        return legacyParts;
    }

    @Override
    public Set<String> columnsMissingFromSomeParts() {
        return columnsMissingFromSomeParts;
    }
}
