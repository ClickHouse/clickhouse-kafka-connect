package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** A table that passes every rule; tests change one field to break one rule. */
public final class FakeMetadata implements MetadataSource {

    public static final String NAME = "shop.orders";
    public static final String UUID = "u1";

    public final List<Part> parts = new ArrayList<>();
    public final List<List<String>> sortKey = new ArrayList<>(List.of(List.of("id", "UInt64")));
    public final List<Mark> marks = new ArrayList<>();
    public int activePartsReads;
    public int eligibilityReads;

    /** Rows by {@code partition/block}, for {@link #rowsInBlock}; none unless set. */
    public final Map<String, Long> blockRows = new HashMap<>();

    TableInfo table = new TableInfo("MergeTree", "MergeTree ORDER BY id", "id", UUID);
    String databaseEngine = "Atomic";
    final List<Column> columns = new ArrayList<>(List.of(new Column("id", "UInt64", "", "", true)));
    public final Map<String, String> settings =
            new HashMap<>(
                    Map.of("enable_block_number_column", "1", "enable_block_offset_column", "1"));
    final Set<String> legacyParts = new HashSet<>();
    final Set<String> columnsMissingFromSomeParts = new HashSet<>();

    public FakeMetadata() {}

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
    public TableSnapshot eligibility() {
        eligibilityReads++;
        if (table == null) {
            return TableSnapshot.missing(NAME);
        }
        return TableSnapshot.of(
                NAME, table, databaseEngine, settings, List.of(), Set.of(), Set.of());
    }

    /** The table as it is now, without counting a read. */
    public TableInfo info() {
        return table;
    }

    /** The table is gone. */
    public void drop() {
        table = null;
    }

    /** The table is there again, with this engine and UUID. */
    public void recreate(String engine, String uuid) {
        table = new TableInfo(engine, engine + " ORDER BY id", "id", uuid);
    }

    @Override
    public List<Part> activeParts() {
        activePartsReads++;
        return List.copyOf(parts);
    }

    @Override
    public long rowsInBlock(String partition, long block) {
        return blockRows.getOrDefault(partition + "/" + block, 0L);
    }

    @Override
    public List<List<String>> sortKey() {
        return List.copyOf(sortKey);
    }

    // the marks of the parts asked for, cut over the first keyColumns columns
    @Override
    public List<Mark> marks(Collection<Part> asked, int keyColumns) {
        Set<String> names = new HashSet<>();
        asked.forEach(p -> names.add(p.name()));
        List<Mark> found = new ArrayList<>();
        for (Mark mark : marks) {
            if (names.contains(mark.part())) {
                found.add(
                        new Mark(
                                mark.part(),
                                mark.rows(),
                                mark.cut().map(c -> c.subList(0, keyColumns))));
            }
        }
        return found;
    }
}
