package com.clickhouse.kafka.connect.source.model;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Proves what a read delivered, from the read itself: which required blocks the answering server's
 * parts cover, and that every row belongs where it says it does.
 */
public final class ReadChecks {

    private ReadChecks() {}

    /**
     * @param presentParts the parts the answering server had when the query started, from its
     *     marker rows; a fresh-part read has its part's own marker
     * @throws IncompleteReadException if a row lies outside its part's block range
     * @throws IdentityConflictException if a row identity repeats, a row isn't the unit's, or the
     *     server names a part that isn't a valid part name
     */
    public static ReadResult check(ReadUnit unit, List<ReadRow> rows, Set<String> presentParts) {
        Map<String, PartName> parts = new HashMap<>();
        presentParts.forEach(part -> parts.computeIfAbsent(part, ReadChecks::partName));
        IntervalSet required = unit.requiredBlocks();
        Set<RowId> seen = new HashSet<>();
        for (ReadRow row : rows) {
            RowId id = row.id();
            if (!id.partition().equals(unit.partition())) {
                throw new IdentityConflictException(
                        row + " isn't in partition " + unit.partition());
            }
            PartName part = parts.computeIfAbsent(row.part(), ReadChecks::partName);
            if (id.block() < part.minBlock() || id.block() > part.maxBlock()) {
                throw new IncompleteReadException(row + " lies outside its part's block range");
            }
            if (!required.contains(id.block())) {
                throw new IdentityConflictException(row + " isn't a block of " + unit);
            }
            if (!seen.add(id)) {
                throw new IdentityConflictException("row " + id + " came back twice in " + unit);
            }
        }
        // a part counts once, whether it sent a marker, rows, or both
        IntervalSet covered = IntervalSet.empty();
        for (PartName part : parts.values()) {
            covered = covered.union(part.blocks());
        }
        return new ReadResult(rows, required.minus(covered));
    }

    private static PartName partName(String name) {
        try {
            return PartName.parse(name);
        } catch (IllegalArgumentException e) {
            throw new IdentityConflictException("the server returned " + e.getMessage(), e);
        }
    }
}
