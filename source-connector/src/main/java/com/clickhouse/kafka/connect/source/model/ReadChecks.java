package com.clickhouse.kafka.connect.source.model;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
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
        Set<RowId> seen = new HashSet<>();
        for (ReadRow row : rows) {
            PartName part = parts.computeIfAbsent(row.part(), ReadChecks::partName);
            ReadResultRules.requireRow(unit, row, part, seen);
        }
        // a part counts once, whether it sent a marker, rows, or both
        IntervalSet covered = IntervalSet.empty();
        for (PartName part : parts.values()) {
            covered = covered.union(part.blocks());
        }
        return new ReadResult(rows, unit.requiredBlocks().minus(covered));
    }

    private static PartName partName(String name) {
        try {
            return PartName.parse(name);
        } catch (IllegalArgumentException e) {
            throw new IdentityConflictException("the server returned " + e.getMessage(), e);
        }
    }
}
