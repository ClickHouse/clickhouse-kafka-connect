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
import java.util.stream.LongStream;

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
 *
 * <p>A huge block read in key slices is the slot's from its first committed slice: it is kept with
 * the hash of its slice plan until the last slice adds it to the delivered set, and every
 * closed-set check counts it as delivered, so no plan ever takes a block whose slices are part
 * done. Its fingerprint stays as long as it is being sliced, whatever the cap and whatever part
 * holds it now: a reuse of its number must stop the task before the rest of its slices are read.
 */
public final class SlotProgress {

    /**
     * Fingerprints kept per slot, the newest blocks first. ClickHouse refuses inserts into a
     * partition above {@code parts_to_throw_insert} (3,000 active parts by default), and slots
     * spread blocks evenly, so a slot holds about 190 active fresh parts at most: 1,000 leaves five
     * times that and keeps the value under about 60 KiB.
     *
     * <p>The blocks being sliced keep theirs on top of the cap. Their number is bounded: a task
     * hands slices out block after block, so a block it opened stays open only while one of its
     * slices is being read, or while it is the block whose slices are handed out next; that is at
     * most {@code reader.threads} + 1 (5) per task, about 100 bytes each with its {@code ks} entry.
     * (A block whose part is not visible is passed over and stays open meanwhile.)
     */
    public static final int MAX_FINGERPRINTS = 1_000;

    private final String partition;
    private final int slot;
    private final IntervalSet positions;
    private final Map<String, String> fingerprints;
    private final Map<Long, String> slicing;

    private SlotProgress(
            String partition,
            int slot,
            IntervalSet positions,
            Map<String, String> fingerprints,
            Map<Long, String> slicing) {
        this.partition = Objects.requireNonNull(partition);
        this.slot = slot;
        this.positions = Objects.requireNonNull(positions);
        this.fingerprints = fingerprints;
        this.slicing = slicing;
    }

    public static SlotProgress empty(String partition, int slot) {
        return new SlotProgress(partition, slot, IntervalSet.empty(), Map.of(), Map.of());
    }

    /**
     * @param slicing the slot's blocks with committed key slices, by block, with their slice plan's
     *     hash
     * @throws IllegalArgumentException if a fingerprint isn't keyed by a part name, or a block
     *     being sliced isn't one of this slot's or is delivered already
     */
    public static SlotProgress of(
            String partition,
            int slot,
            IntervalSet positions,
            Map<String, String> fingerprints,
            Map<Long, String> slicing) {
        SlotProgress progress = of(partition, slot, positions, fingerprints);
        for (Map.Entry<Long, String> block : slicing.entrySet()) {
            long number = block.getKey();
            if (Slots.slotOf(number) != slot || positions.contains(Slots.position(number))) {
                throw new IllegalArgumentException(
                        "block " + number + " can't be sliced by slot " + slot + ": " + positions);
            }
            Objects.requireNonNull(block.getValue());
        }
        return new SlotProgress(
                partition, slot, positions, progress.fingerprints, Map.copyOf(slicing));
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
                partition, slot, positions, Map.copyOf(new TreeMap<>(fingerprints)), Map.of());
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
     * This progress with {@code asInserted}, fingerprints of parts as inserted that the slot read
     * (by part name), then only the fingerprints {@link #withFingerprints(List)} keeps.
     *
     * @throws IllegalArgumentException if a fingerprint isn't keyed by a part name
     */
    public SlotProgress withPartFingerprints(
            Map<String, String> asInserted, List<Part> activeParts) {
        Map<String, String> updated = new HashMap<>(fingerprints);
        for (Map.Entry<String, String> read : asInserted.entrySet()) {
            PartName.problem(read.getKey())
                    .ifPresent(
                            problem -> {
                                throw new IllegalArgumentException("fingerprint of " + problem);
                            });
            updated.put(read.getKey(), Objects.requireNonNull(read.getValue()));
        }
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
        Map<String, String> kept = new TreeMap<>();
        for (String part : candidates.keySet()) {
            long block = PartName.parse(part).minBlock();
            if (slicing.containsKey(block)) {
                kept.put(part, candidates.get(part));
            } else if (active.contains(part) || !heldBlocks.contains(block)) {
                byBlock.put(block, part);
            }
        }
        while (byBlock.size() > MAX_FINGERPRINTS) {
            byBlock.pollFirstEntry();
        }
        byBlock.values().forEach(part -> kept.put(part, candidates.get(part)));
        return kept.equals(fingerprints)
                ? this
                : new SlotProgress(partition, slot, positions, Map.copyOf(kept), slicing);
    }

    /**
     * Whether fingerprints of older delivered blocks may have gone to keep {@link
     * #MAX_FINGERPRINTS}; the blocks being sliced keep theirs and don't count.
     */
    public boolean fingerprintsAreCapped() {
        return cappedFingerprintBlocks().count() >= MAX_FINGERPRINTS;
    }

    /** The lowest block not being sliced that a fingerprint is kept for, if any. */
    public OptionalLong lowestFingerprintedBlock() {
        return cappedFingerprintBlocks().min();
    }

    // the blocks of the fingerprints the cap applies to
    private LongStream cappedFingerprintBlocks() {
        return fingerprints.keySet().stream()
                .mapToLong(part -> PartName.parse(part).minBlock())
                .filter(block -> !slicing.containsKey(block));
    }

    /**
     * This progress plus {@code block}, which the slot itself has read.
     *
     * @param closedSets the blocks of every plan of the partition
     * @throws IdentityConflictException if the block belongs to another slot or to a plan
     */
    public SlotProgress withBlock(long block, IntervalSet closedSets) {
        requireClaimable(block, closedSets);
        long position = Slots.position(block);
        if (positions.contains(position)) {
            return this;
        }
        Map<Long, String> stillSlicing = slicing;
        if (slicing.containsKey(block)) {
            Map<Long, String> left = new HashMap<>(slicing);
            left.remove(block);
            stillSlicing = Map.copyOf(left);
        }
        return new SlotProgress(
                partition, slot, positions.with(position), fingerprints, stillSlicing);
    }

    /**
     * This progress with {@code block} being read in key slices of the plan {@code slicePlanHash}:
     * a slice of it is committed, the block isn't delivered yet.
     *
     * @param closedSets the blocks of every plan of the partition
     * @throws IdentityConflictException if the block belongs to another slot or to a plan, is
     *     delivered already, or is being sliced by another plan
     */
    public SlotProgress withSlicing(long block, String slicePlanHash, IntervalSet closedSets) {
        requireClaimable(block, closedSets);
        if (positions.contains(Slots.position(block))) {
            throw claim(block, "is delivered already, so it has no slices left");
        }
        String current = slicing.get(block);
        if (slicePlanHash.equals(current)) {
            return this;
        }
        if (current != null) {
            throw claim(block, "is being sliced by plan " + current + ", not " + slicePlanHash);
        }
        Map<Long, String> more = new HashMap<>(slicing);
        more.put(block, slicePlanHash);
        return new SlotProgress(partition, slot, positions, fingerprints, Map.copyOf(more));
    }

    private void requireClaimable(long block, IntervalSet closedSets) {
        if (Slots.slotOf(block) != slot) {
            throw claim(block, "belongs to slot " + Slots.slotOf(block));
        }
        if (closedSets.contains(block)) {
            throw claim(block, "is in a closed set, so a tile delivers it");
        }
    }

    /**
     * The blocks in {@code blocks} that are this slot's: delivered, or being sliced. Only the
     * overlap is put in block space, so a long delivered history costs its ranges.
     */
    public IntervalSet deliveredWithin(IntervalSet blocks) {
        IntervalSet delivered =
                Slots.toBlocks(slot, Slots.positionsWithin(slot, blocks).intersect(positions));
        if (slicing.isEmpty()) {
            return delivered;
        }
        IntervalSet.Builder sliced = IntervalSet.builder();
        new TreeMap<>(slicing)
                .keySet()
                .forEach(
                        block -> {
                            if (blocks.contains(block)) {
                                sliced.add(block, block);
                            }
                        });
        return delivered.union(sliced.build());
    }

    /** The positions of the blocks being sliced, in slot space. */
    public IntervalSet slicingPositions() {
        IntervalSet.Builder sliced = IntervalSet.builder();
        new TreeMap<>(slicing)
                .keySet()
                .forEach(
                        block -> {
                            long position = Slots.position(block);
                            sliced.add(position, position);
                        });
        return sliced.build();
    }

    /** The blocks with committed key slices and not delivered yet, with their slice plan's hash. */
    public Map<Long, String> slicing() {
        return slicing;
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
                && fingerprints.equals(other.fingerprints)
                && slicing.equals(other.slicing);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, slot, positions, fingerprints, slicing);
    }

    @Override
    public String toString() {
        return "slot "
                + slot
                + " of "
                + partition
                + ": "
                + positions
                + (slicing.isEmpty() ? "" : ", slicing " + new TreeMap<>(slicing).keySet());
    }
}
