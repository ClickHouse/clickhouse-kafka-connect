package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.CommittedSlices;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import com.clickhouse.kafka.connect.source.task.unit.slot.SliceSources;
import java.util.List;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** A task's key slicing over the table's index and its committed offsets. */
final class TaskSlices implements SliceSources {

    private final String table;
    private final MetadataSource metadata;
    private final OffsetStorageReader offsets;
    private final RuntimeGuards guards;

    TaskSlices(
            String table,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            RuntimeGuards guards) {
        this.table = table;
        this.metadata = metadata;
        this.offsets = offsets;
        this.guards = guards;
    }

    // the key prefix the snapshot's tiles are cut on
    @Override
    public List<List<String>> keyColumns() {
        return TilePlanner.keyColumns(
                metadata.snapshot().table().orElseThrow(), metadata.sortKey());
    }

    @Override
    public List<Mark> marks(Part part, int keyColumns) {
        return metadata.marks(List.of(part), keyColumns);
    }

    @Override
    public String hash(Plan slicePlan) {
        return StoredPlan.of(slicePlan).hash();
    }

    @Override
    public void requirePlannedPart(Plan slicePlan, long block, Part part) {
        guards.checkSlicePart(slicePlan, block, part);
    }

    @Override
    public CommittedSlices committed(String partition, int slot, long block, String slicePlanHash) {
        return OffsetStore.committedSlices(offsets, table, partition, slot, block, slicePlanHash);
    }
}
