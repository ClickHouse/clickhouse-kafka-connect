package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.CommittedSlices;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The huge blocks this task reads in key slices. A block its slot entry says is being sliced is
 * adopted with its committed plan, never planned again; a fresh part over W is planned from its
 * marks. A block whose slices can't be planned, or whose slices were dropped before any committed,
 * is read whole, as before, for the rest of the task's life. Slices and the whole block never mix:
 * a sliced block is never handed out whole, and a block handed out whole is never sliced.
 */
final class KeySlices {

    private static final Logger LOG = LoggerFactory.getLogger(KeySlices.class);

    private final SliceSources sources;
    private final KeySlicer slicer;
    private final long maxRows;
    private final Map<String, SlicedBlock> blocks = new LinkedHashMap<>();
    private final Set<String> whole = new HashSet<>();
    private List<List<String>> keyColumns;

    /**
     * @param maxRows W
     */
    KeySlices(SliceSources sources, long maxRows) {
        this.sources = sources;
        this.slicer = new KeySlicer(maxRows);
        this.maxRows = maxRows;
    }

    /**
     * After a scan: every block of {@code work} its slot entry says is being sliced is adopted, and
     * every fresh part over W not handed out whole is sliced, if it can be.
     *
     * @param progress a slot's progress in a partition, as committed or delivered in this task
     */
    void register(List<SlotWork> work, ProgressBook progress) {
        for (SlotWork w : work) {
            adopt(w, progress.of(w.partition(), w.slot()));
            if (w.fresh() && w.partRows() > maxRows) {
                long block = w.blocks().ranges().get(0)[0];
                String id = SlicedBlock.id(w.partition(), w.slot(), block);
                if (!blocks.containsKey(id) && !whole.contains(id)) {
                    plan(w, block, id);
                }
            }
        }
    }

    // the block's slices are part committed: only that plan may read the rest
    private void adopt(SlotWork w, SlotProgress progress) {
        for (Map.Entry<Long, String> sliced : new TreeMap<>(progress.slicing()).entrySet()) {
            long block = sliced.getKey();
            String id = SlicedBlock.id(w.partition(), w.slot(), block);
            if (blocks.containsKey(id) || !w.blocks().contains(block)) {
                continue;
            }
            CommittedSlices committed =
                    sources.committed(w.partition(), w.slot(), block, sliced.getValue());
            whole.remove(id);
            blocks.put(
                    id,
                    new SlicedBlock(
                            w.partition(),
                            w.slot(),
                            block,
                            committed.plan(),
                            committed.hash(),
                            committed.done()));
            LOG.info(
                    "block {} of slot {} in {} continues in the key slices of its plan {}: {}"
                            + " committed",
                    block,
                    w.slot(),
                    w.partition(),
                    committed.hash(),
                    committed.done());
        }
    }

    private void plan(SlotWork w, long block, String id) {
        if (keyColumns == null) {
            keyColumns = sources.keyColumns();
        }
        Optional<Plan> plan =
                slicer.slices(
                        w.partSource(),
                        keyColumns,
                        keyColumns.isEmpty()
                                ? List.of()
                                : sources.marks(w.partSource(), keyColumns.size()));
        if (plan.isEmpty()) {
            whole.add(id);
            return;
        }
        blocks.put(
                id,
                new SlicedBlock(
                        w.partition(),
                        w.slot(),
                        block,
                        plan.get(),
                        sources.hash(plan.get()),
                        IntervalSet.empty()));
        LOG.info(
                "block {} of slot {} in {} has {} rows: read in {} key slices",
                block,
                w.slot(),
                w.partition(),
                w.partRows(),
                plan.get().units().size());
    }

    /**
     * Before a slice of {@code block} is read from {@code part}.
     *
     * @throws com.clickhouse.kafka.connect.source.error.ReusedBlockNumberException if the part is
     *     another insert under the block's number than the one its slice plan was cut from
     */
    void requirePlannedPart(SlicedBlock block, Part part) {
        sources.requirePlannedPart(block.plan(), block.block(), part);
    }

    /** The positions of the blocks read in slices in a slot of a partition, in slot space. */
    IntervalSet positions(String partition, int slot) {
        List<Long> sliced = new ArrayList<>();
        for (SlicedBlock b : blocks.values()) {
            if (b.slot() == slot && b.partition().equals(partition)) {
                sliced.add(Slots.position(b.block()));
            }
        }
        sliced.sort(Long::compare);
        IntervalSet.Builder positions = IntervalSet.builder();
        sliced.forEach(p -> positions.add(p, p));
        return positions.build();
    }

    /** In the order they were found. */
    List<SlicedBlock> blocks() {
        return new ArrayList<>(blocks.values());
    }

    /** The block is delivered: its last slice is sent. */
    void finished(SlicedBlock block) {
        blocks.remove(block.id());
    }

    /**
     * Nothing of the block was committed and no slice of it can open its slices: it is read whole
     * from now on.
     */
    void readWhole(SlicedBlock block) {
        blocks.remove(block.id());
        whole.add(block.id());
        LOG.warn(
                "{}: every slice left read too few rows to open the block's slices, so it is read"
                        + " whole, in one transaction above max.rows.per.transaction",
                block);
    }

    /** A slot's progress in a partition, as delivered so far. */
    interface ProgressBook {
        SlotProgress of(String partition, int slot);
    }
}
