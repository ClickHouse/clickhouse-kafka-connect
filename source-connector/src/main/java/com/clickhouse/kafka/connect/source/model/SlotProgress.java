package com.clickhouse.kafka.connect.source.model;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

/**
 * What one slot of a partition has delivered: its blocks, kept as slot positions (see {@link
 * Slots}), and the fingerprints of the fresh parts it read. The delivered set only grows, and only
 * by blocks of this slot that are in no closed set: a closed-set block is a plan's to deliver.
 *
 * <p>A fingerprint ({@code hash_of_all_files} by part name) is kept for each part as inserted that
 * the slot read while that part is still active, so a block number given to a new insert after its
 * part was lost shows up as a changed or unknown part ({@code REUSE}). It goes once a merge or a
 * mutation holds the block; it stays while no active part holds it (a table being reloaded shows no
 * parts for a moment).
 */
public final class SlotProgress {

    /**
     * Fingerprints kept per slot, the newest blocks first. ClickHouse refuses inserts into a
     * partition above {@code parts_to_throw_insert} (3,000 active parts by default), and slots
     * spread blocks evenly, so a slot holds about 190 active fresh parts at most: 1,000 leaves five
     * times that and keeps the value under about 60 KiB.
     */
    public static final int MAX_FINGERPRINTS = 1_000;

    private final String partition;
    private final int slot;
    private final IntervalSet positions;
    private final Map<String, String> fingerprints;

    private SlotProgress(
            String partition, int slot, IntervalSet positions, Map<String, String> fingerprints) {
        this.partition = Objects.requireNonNull(partition);
        this.slot = slot;
        this.positions = Objects.requireNonNull(positions);
        this.fingerprints = fingerprints;
    }

    public static SlotProgress empty(String partition, int slot) {
        return new SlotProgress(partition, slot, IntervalSet.empty(), Map.of());
    }

    /**
     * @throws IllegalArgumentException if a fingerprint isn't keyed by a part name
     */
    public static SlotProgress of(
            String partition, int slot, IntervalSet positions, Map<String, String> fingerprints) {
        for (String part : fingerprints.keySet()) {
            PartName.problem(part)
                    .ifPresent(
                            problem -> {
                                throw new IllegalArgumentException("fingerprint of " + problem);
                            });
        }
        return new SlotProgress(
                partition, slot, positions, Map.copyOf(new TreeMap<>(fingerprints)));
    }

    /**
     * This progress with the fingerprint of {@code read}, a part as inserted that the slot read,
     * then only the fingerprints {@link #withFingerprints} keeps.
     */
    public SlotProgress withFingerprint(Part read, List<Part> activeParts) {
        Map<String, String> updated = new HashMap<>(fingerprints);
        updated.put(read.name(), read.hashOfAllFiles());
        return withOnly(updated, activeParts);
    }

    /**
     * This progress without the fingerprints of parts a merge or mutation replaced: an active part
     * other than the one fingerprinted holds the block. At most {@link #MAX_FINGERPRINTS} stay, of
     * the newest blocks.
     */
    public SlotProgress withFingerprints(List<Part> activeParts) {
        return withOnly(fingerprints, activeParts);
    }

    private SlotProgress withOnly(Map<String, String> candidates, List<Part> activeParts) {
        Set<String> active = new HashSet<>();
        List<Part> ofPartition = new ArrayList<>();
        for (Part part : activeParts) {
            if (part.partitionId().equals(partition)) {
                active.add(part.name());
                ofPartition.add(part);
            }
        }
        ofPartition.sort(Comparator.comparingLong(Part::minBlock));
        IntervalSet.Builder held = IntervalSet.builder();
        ofPartition.forEach(part -> held.add(part.minBlock(), part.maxBlock()));
        IntervalSet heldBlocks = held.build();
        TreeMap<Long, String> byBlock = new TreeMap<>();
        for (String part : candidates.keySet()) {
            long block = PartName.parse(part).minBlock();
            if (active.contains(part) || !heldBlocks.contains(block)) {
                byBlock.put(block, part);
            }
        }
        while (byBlock.size() > MAX_FINGERPRINTS) {
            byBlock.pollFirstEntry();
        }
        Map<String, String> kept = new TreeMap<>();
        byBlock.values().forEach(part -> kept.put(part, candidates.get(part)));
        return kept.equals(fingerprints)
                ? this
                : new SlotProgress(partition, slot, positions, Map.copyOf(kept));
    }

    /** Whether older fingerprints may have gone to keep {@link #MAX_FINGERPRINTS}. */
    public boolean fingerprintsAreCapped() {
        return fingerprints.size() >= MAX_FINGERPRINTS;
    }

    /** The lowest block a fingerprint is kept for, if any. */
    public OptionalLong lowestFingerprintedBlock() {
        return fingerprints.keySet().stream()
                .mapToLong(part -> PartName.parse(part).minBlock())
                .min();
    }

    /**
     * This progress plus {@code block}, which the slot itself has read.
     *
     * @param closedSets the blocks of every plan of the partition
     * @throws IdentityConflictException if the block belongs to another slot or to a plan
     */
    public SlotProgress withBlock(long block, IntervalSet closedSets) {
        if (Slots.slotOf(block) != slot) {
            throw claim(block, "belongs to slot " + Slots.slotOf(block));
        }
        if (closedSets.contains(block)) {
            throw claim(block, "is in a closed set, so a tile delivers it");
        }
        long position = Slots.position(block);
        return positions.contains(position)
                ? this
                : new SlotProgress(partition, slot, positions.with(position), fingerprints);
    }

    /**
     * The delivered blocks that lie in {@code blocks}: only the overlap is put in block space, so a
     * long delivered history costs its ranges.
     */
    public IntervalSet deliveredWithin(IntervalSet blocks) {
        return Slots.toBlocks(slot, Slots.positionsWithin(slot, blocks).intersect(positions));
    }

    public boolean contains(long block) {
        return Slots.slotOf(block) == slot && positions.contains(Slots.position(block));
    }

    public String partition() {
        return partition;
    }

    public int slot() {
        return slot;
    }

    public IntervalSet positions() {
        return positions;
    }

    /** The blocks in block space; one range per block, so meant for small sets and tests. */
    public IntervalSet blocks() {
        return Slots.toBlocks(slot, positions);
    }

    /** {@code hash_of_all_files} by part name. */
    public Map<String, String> fingerprints() {
        return fingerprints;
    }

    private IdentityConflictException claim(long block, String why) {
        return new IdentityConflictException(
                "slot "
                        + slot
                        + " of partition "
                        + partition
                        + " claimed block "
                        + block
                        + ", which "
                        + why);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof SlotProgress)) {
            return false;
        }
        SlotProgress other = (SlotProgress) o;
        return slot == other.slot
                && partition.equals(other.partition)
                && positions.equals(other.positions)
                && fingerprints.equals(other.fingerprints);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, slot, positions, fingerprints);
    }

    @Override
    public String toString() {
        return "slot " + slot + " of " + partition + ": " + positions;
    }
}
