package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One piece of work to read: a key tile over a partition's closed block set, or one fresh part read
 * by name. Its required blocks are the blocks the read must prove it covered.
 */
public final class ReadUnit {

    /**
     * The most block ranges a closed set may have: more make the query too large to parse and slow
     * to filter. The planner stays below.
     */
    public static final int MAX_CLOSED_SET_RANGES = 1_000;

    public enum Kind {
        TILE,
        FRESH_PART,
        /** Blocks a merge took before their slot read them, read from the part holding them. */
        HOLDING_PART
    }

    private final Kind kind;
    private final String partition;
    private final IntervalSet requiredBlocks;
    private final List<String> keyColumns;
    private final KeyRange range;
    private final String extraPredicate; // null when there is none
    private final String part; // fresh parts only

    private ReadUnit(
            Kind kind,
            String partition,
            IntervalSet requiredBlocks,
            List<String> keyColumns,
            KeyRange range,
            String extraPredicate,
            String part) {
        this.kind = kind;
        this.partition = Objects.requireNonNull(partition);
        this.requiredBlocks = Objects.requireNonNull(requiredBlocks);
        this.keyColumns = List.copyOf(keyColumns);
        this.range = Objects.requireNonNull(range);
        this.extraPredicate = extraPredicate;
        this.part = part;
    }

    /**
     * @param keyColumns the sort-key expressions the range's values are compared with, in order
     * @param extraPredicate a SQL condition for rows no key range covers, or null
     */
    public static ReadUnit tile(
            String partition,
            IntervalSet closedSet,
            List<String> keyColumns,
            KeyRange range,
            String extraPredicate) {
        return new ReadUnit(
                Kind.TILE, partition, closedSet, keyColumns, range, extraPredicate, null);
    }

    public static ReadUnit freshPart(String partition, String part, long block) {
        PartName name = PartName.parse(part);
        if (!name.partition().equals(partition)
                || name.minBlock() != block
                || name.maxBlock() != block) {
            throw new IllegalArgumentException(part + " isn't block " + block + " of " + partition);
        }
        return new ReadUnit(
                Kind.FRESH_PART,
                partition,
                IntervalSet.of(block),
                List.of(),
                KeyRange.all(),
                null,
                part);
    }

    /**
     * @param blocks undelivered blocks of one slot, all inside {@code holdingPart}'s block range
     */
    public static ReadUnit mergedAway(String partition, String holdingPart, IntervalSet blocks) {
        PartName name = PartName.parse(holdingPart);
        if (!name.partition().equals(partition)
                || blocks.isEmpty()
                || !blocks.minus(name.blocks()).isEmpty()) {
            throw new IllegalArgumentException(
                    holdingPart + " doesn't hold blocks " + blocks + " of " + partition);
        }
        return new ReadUnit(
                Kind.HOLDING_PART, partition, blocks, List.of(), KeyRange.all(), null, holdingPart);
    }

    public Kind kind() {
        return kind;
    }

    public String partition() {
        return partition;
    }

    public IntervalSet requiredBlocks() {
        return requiredBlocks;
    }

    public List<String> keyColumns() {
        return keyColumns;
    }

    public KeyRange range() {
        return range;
    }

    public Optional<String> extraPredicate() {
        return Optional.ofNullable(extraPredicate);
    }

    public Optional<String> part() {
        return Optional.ofNullable(part);
    }

    @Override
    public String toString() {
        switch (kind) {
            case TILE:
                return "tile " + range + " of " + partition + " over " + requiredBlocks;
            case FRESH_PART:
                return "fresh part " + part;
            case HOLDING_PART:
                return "blocks " + requiredBlocks + " of " + part;
            default:
                throw new IllegalStateException("unit kind " + kind + " has no description");
        }
    }
}
