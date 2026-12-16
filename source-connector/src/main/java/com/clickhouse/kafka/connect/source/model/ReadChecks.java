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
     * @param presentParts the parts the answering server had when the query started (none for a
     *     fresh-part read, whose rows prove the part)
     * @throws IncompleteReadException if a row lies outside its part's block range
     * @throws IdentityConflictException if a row identity repeats, or a row isn't the unit's
     */
    public static ReadResult check(ReadUnit unit, List<ReadRow> rows, Set<String> presentParts) {
        Map<String, PartName> parts = new HashMap<>();
        IntervalSet covered = IntervalSet.empty();
        for (String part : presentParts) {
            covered = covered.union(parts.computeIfAbsent(part, PartName::parse).blocks());
        }
        Set<RowId> seen = new HashSet<>();
        for (ReadRow row : rows) {
            RowId id = row.id();
            if (!id.partition().equals(unit.partition())) {
                throw new IdentityConflictException(
                        row + " isn't in partition " + unit.partition());
            }
            PartName part = parts.computeIfAbsent(row.part(), PartName::parse);
            if (!part.blocks().contains(id.block())) {
                throw new IncompleteReadException(row + " lies outside its part's block range");
            }
            if (!unit.requiredBlocks().contains(id.block())) {
                throw new IdentityConflictException(row + " isn't a block of " + unit);
            }
            if (!seen.add(id)) {
                throw new IdentityConflictException("row " + id + " came back twice in " + unit);
            }
            covered = covered.union(part.blocks());
        }
        return new ReadResult(rows, unit.requiredBlocks().minus(covered));
    }
}
