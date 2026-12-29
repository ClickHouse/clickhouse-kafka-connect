package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One piece of work to read: a key tile over a partition's closed block set (over every part of the
 * partition, or only the named parts that hold it), one fresh part read by name, or blocks read
 * from the part holding them. Its required blocks are the blocks the read must prove it covered.
 */
public final class ReadUnit {

    /**
     * The most block ranges a closed set may have: more make the query too large to parse and slow
     * to filter. The planner stays below.
     */
    public static final int MAX_CLOSED_SET_RANGES = 1_000;

    public enum Kind {
        TILE,
        /**
         * A tile read only from the named parts that hold its closed set: a catch-up round's, whose
         * blocks are a small share of the partition.
         */
        HINTED_TILE,
        FRESH_PART,
        /** Blocks a merge took before their slot read them, read from the part holding them. */
        HOLDING_PART,
        /**
         * One key slice of a huge block, read from the part holding the block now: its fresh part,
         * or the part a merge moved it to.
         */
        KEY_SLICE
    }

    private final Kind kind;
    private final String partition;
    private final IntervalSet requiredBlocks;
    private final List<String> keyColumns;
    private final KeyRange range;
    private final String extraPredicate; // null when there is none
    private final String part; // fresh and holding parts only
    private final List<String> hintedParts; // hinted tiles only

    private ReadUnit(
            Kind kind,
            String partition,
            IntervalSet requiredBlocks,
            List<String> keyColumns,
            KeyRange range,
            String extraPredicate,
            String part,
            List<String> hintedParts) {
        this.kind = kind;
        this.partition = Objects.requireNonNull(partition);
        this.requiredBlocks = Objects.requireNonNull(requiredBlocks);
        this.keyColumns = List.copyOf(keyColumns);
        this.range = Objects.requireNonNull(range);
        this.extraPredicate = extraPredicate;
        this.part = part;
        this.hintedParts = List.copyOf(hintedParts);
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
                Kind.TILE,
                partition,
                closedSet,
                keyColumns,
                range,
                extraPredicate,
                null,
                List.of());
    }

    /**
     * A tile read only from {@code parts}: the read counts only those still active after its
     * snapshot, so a part merged meanwhile leaves it incomplete and the next attempt names the part
     * that holds the blocks now.
     *
     * @param parts the active parts whose block ranges meet the closed set; may be empty, which
     *     covers nothing
     */
    public static ReadUnit hintedTile(
            String partition,
            IntervalSet closedSet,
            List<String> keyColumns,
            KeyRange range,
            String extraPredicate,
            List<String> parts) {
        for (String name : parts) {
            if (!PartName.parse(name).partition().equals(partition)) {
                throw new IllegalArgumentException(name + " isn't a part of " + partition);
            }
        }
        return new ReadUnit(
                Kind.HINTED_TILE,
                partition,
                closedSet,
                keyColumns,
                range,
                extraPredicate,
                null,
                parts);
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
                part,
                List.of());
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
                Kind.HOLDING_PART,
                partition,
                blocks,
                List.of(),
                KeyRange.all(),
                null,
                holdingPart,
                List.of());
    }

    /**
     * A key slice of {@code block}, read from {@code part} by the block's number and the slice's
     * key range: the same rows whether the part is the block's fresh part or a merge holds it.
     *
     * @param keyColumns the sort-key expressions the range's values are compared with, in order
     * @param extraPredicate a SQL condition for rows no key range covers, or null
     */
    public static ReadUnit keySlice(
            String partition,
            String part,
            long block,
            List<String> keyColumns,
            KeyRange range,
            String extraPredicate) {
        PartName name = PartName.parse(part);
        if (!name.partition().equals(partition) || !name.blocks().contains(block)) {
            throw new IllegalArgumentException(
                    part + " doesn't hold block " + block + " of " + partition);
        }
        return new ReadUnit(
                Kind.KEY_SLICE,
                partition,
                IntervalSet.of(block),
                keyColumns,
                range,
                extraPredicate,
                part,
                List.of());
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

    /** The parts a hinted tile reads; none for any other kind. */
    public List<String> hintedParts() {
        return hintedParts;
    }

    @Override
    public String toString() {
        switch (kind) {
            case TILE:
                return "tile " + range + " of " + partition + " over " + requiredBlocks;
            case HINTED_TILE:
                return "tile "
                        + range
                        + " of "
                        + partition
                        + " over "
                        + requiredBlocks
                        + " in parts "
                        + hintedParts;
            case FRESH_PART:
                return "fresh part " + part;
            case HOLDING_PART:
                return "blocks " + requiredBlocks + " of " + part;
            case KEY_SLICE:
                return "key slice "
                        + range
                        + extraPredicate().map(p -> " " + p).orElse("")
                        + " of block "
                        + requiredBlocks
                        + " in "
                        + part;
            default:
                throw new IllegalStateException("unit kind " + kind + " has no description");
        }
    }
}
