package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.CommittedSlices;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.List;

/**
 * A table without marks, so no part can be cut into key slices, and no committed slices; its block
 * numbers are never reused, so any part may be sliced.
 */
public final class FakeSliceSources implements SliceSources {

    final List<List<String>> keyColumns = new ArrayList<>(List.of(List.of("id", "UInt64")));
    final List<Mark> marks = new ArrayList<>();

    @Override
    public List<List<String>> keyColumns() {
        return keyColumns;
    }

    @Override
    public List<Mark> marks(Part part, int keyColumns) {
        List<Mark> found = new ArrayList<>();
        for (Mark mark : marks) {
            if (mark.part().equals(part.name())) {
                found.add(mark);
            }
        }
        return found;
    }

    @Override
    public String hash(Plan slicePlan) {
        return Integer.toHexString(slicePlan.hashCode());
    }

    @Override
    public void requirePlannedPart(Plan slicePlan, long block, Part part) {}

    @Override
    public CommittedSlices committed(String partition, int slot, long block, String hash) {
        throw new IdentityConflictException("no slices are committed here");
    }
}
