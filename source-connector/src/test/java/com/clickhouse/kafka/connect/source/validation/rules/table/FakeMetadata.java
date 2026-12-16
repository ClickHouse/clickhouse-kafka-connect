package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** A table that passes every rule; tests change one field to break one rule. */
final class FakeMetadata implements MetadataSource {

    static final String NAME = "shop.orders";

    TableInfo table = new TableInfo("MergeTree", "MergeTree ORDER BY id", "id", "u1");
    String databaseEngine = "Atomic";
    final List<Column> columns = new ArrayList<>(List.of(new Column("id", "UInt64", "", "", true)));
    final Map<String, String> settings =
            new HashMap<>(
                    Map.of("enable_block_number_column", "1", "enable_block_offset_column", "1"));
    final Set<String> legacyParts = new HashSet<>();
    final Set<String> columnsMissingFromSomeParts = new HashSet<>();

    @Override
    public TableSnapshot snapshot() {
        if (table == null) {
            return TableSnapshot.missing(NAME);
        }
        return TableSnapshot.of(
                NAME,
                table,
                databaseEngine,
                settings,
                columns,
                legacyParts,
                columnsMissingFromSomeParts);
    }

    @Override
    public List<Part> activeParts() {
        return List.of();
    }

    @Override
    public List<List<String>> sortKey() {
        return List.of();
    }

    @Override
    public List<Mark> marks(Collection<Part> parts, List<List<String>> keyColumns) {
        return List.of();
    }
}
