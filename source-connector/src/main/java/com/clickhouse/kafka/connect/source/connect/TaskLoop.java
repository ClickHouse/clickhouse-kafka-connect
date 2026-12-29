package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.connect.offsets.StartSet;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.connect.record.RowRecord;
import com.clickhouse.kafka.connect.source.error.DroppedRecordException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.model.ConvertedRead;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.model.port.Retrier;
import com.clickhouse.kafka.connect.source.model.port.TaskEvents;
import com.clickhouse.kafka.connect.source.model.port.UnitSource;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.task.unit.Coverage;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicies;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBacklog;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBook;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotPolicies;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotSources;
import com.clickhouse.kafka.connect.source.task.unit.tile.TilePolicies;
import com.clickhouse.kafka.connect.source.util.ReaderPool;
import com.clickhouse.kafka.connect.source.util.Sleeper;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One task's poll loop (hld-v4 §6 D4, §8.3): up to {@code reader.threads} units are read at once,
 * each whole and with its coverage proven, and each {@code poll()} hands the oldest one's records
 * to Connect as one transaction, ended at its last record; units are committed one at a time, in
 * the order they were picked. Progress lives in memory and in the offsets the records carry;
 * nothing is promoted until the batch is returned, and a failure anywhere cancels the reads in
 * flight and gives their units back to their policies.
 *
 * <p>At most {@code reader.threads} units are held at once, the one being sent included (the pool
 * is filled only when {@code poll()} is called, after Connect committed the previous batch), so a
 * task holds about {@code reader.threads} × W rows. A huge new block is read in key slices of at
 * most W rows, several at once. A unit known to hold more than W rows (a fresh part that couldn't
 * be cut into slices, or a tile or slice by its estimate) is read alone; a merged-away unit's size
 * isn't known before it is read.
 */
public final class TaskLoop {

    static final long COVERAGE_RETRY_MS = 1_000;

    private static final Logger LOG = LoggerFactory.getLogger(TaskLoop.class);

    private final String table;
    private final TaskAssignment assignment;
    private final UnitSource reads;
    private final RecordBuilder records;
    private final MetadataSource metadata;
    private final boolean slots;
    private final OffsetStorageReader offsets;
    private final RuntimeGuards guards;
    private final TransactionContext transactions;
    private final Retrier retries;
    private final Clock clock;
    private final Sleeper sleeper;
    private final long pollIntervalMs;
    private final long coverageTimeoutMs;
    private final long maxRows;
    private final TaskEvents events;

    private final boolean incremental;
    private final boolean roundsPossible;
    private final String controlTopic;
    private final long epoch;
    private boolean startSent;
    private UnitPolicies policies;
    private SlotBook book;
    private SweepCarry sweeps;
    private boolean stale;
    private PostponedTiles postponed;
    private final Set<String> loggedSweeps = new HashSet<>();
    private final ReaderPool<Work, Optional<ConvertedRead<RowRecord>>> pool;
    // the unit taken from the pool and not yet completed, abandoned or postponed
    private Work handling;
    private volatile String dropped;

    TaskLoop(
            SourceConfig config,
            TaskAssignment assignment,
            UnitSource reads,
            RecordBuilder records,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            RuntimeGuards guards,
            TransactionContext transactions,
            Retrier retries,
            Clock clock,
            Sleeper sleeper) {
        this(
                config,
                assignment,
                reads,
                records,
                metadata,
                offsets,
                guards,
                transactions,
                retries,
                clock,
                sleeper,
                TaskEvents.NONE);
    }

    /**
     * @param events what the loop reports as it reads and sends, for the metrics
     */
    TaskLoop(
            SourceConfig config,
            TaskAssignment assignment,
            UnitSource reads,
            RecordBuilder records,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            RuntimeGuards guards,
            TransactionContext transactions,
            Retrier retries,
            Clock clock,
            Sleeper sleeper,
            TaskEvents events) {
        this.events = events;
        this.table = OffsetKeys.table(config.database(), config.table());
        this.assignment = assignment;
        this.reads = reads;
        this.records = records;
        this.metadata = metadata;
        this.slots = config.mode() != Mode.SNAPSHOT && !assignment.slots().isEmpty();
        this.incremental = config.mode() == Mode.INCREMENTAL;
        // catch-up rounds read the slots' backlogs, so any mode with slots may have them
        this.roundsPossible = config.mode() != Mode.SNAPSHOT;
        this.controlTopic = config.controlTopic();
        this.epoch = config.epoch();
        this.offsets = offsets;
        this.guards = guards;
        this.transactions = transactions;
        this.retries = retries;
        this.clock = clock;
        this.sleeper = sleeper;
        this.pollIntervalMs = config.pollIntervalMs();
        this.coverageTimeoutMs = config.coverageTimeoutMs();
        this.maxRows = config.maxRowsPerTransaction();
        this.pool =
                ReaderPool.open(
                        config.readerThreads(),
                        "clickhouse-source-reader-" + table + "-" + assignment.taskId());
    }

    /**
     * @return the records of one unit, or {@code null} when there's nothing to send
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException to stop the task,
     *     also when a reader failed; the reads in flight are cancelled and nothing they read is
     *     sent or remembered
     */
    public List<SourceRecord> poll() throws InterruptedException {
        if (pool.isClosed()) {
            return null;
        }
        try {
            return pollOnce();
        } catch (Throwable t) {
            try {
                rollBack();
            } catch (RuntimeException | Error e) {
                t.addSuppressed(e);
            }
            throw t;
        }
    }

    /** Cancels the reads in flight; a {@code poll()} waiting for one returns {@code null}. */
    public void stop() {
        pool.close();
    }

    private List<SourceRecord> pollOnce() throws InterruptedException {
        if (dropped != null) {
            throw new DroppedRecordException(
                    "a transform or converter dropped "
                            + dropped
                            + " after its transaction committed; that row"
                            + " is missing from the topic, so send the table again");
        }
        guards.check(this::slotProgress, assignment.heldPlans());
        if (policies == null) {
            Optional<StartSet> start =
                    incremental ? startSet() : Optional.of(StartSet.of(Map.of()));
            if (start.isEmpty()) {
                return startEntry();
            }
            start(start.get());
        }
        if (!stale) {
            fill();
        }
        if (pool.isEmpty()) {
            sleeper.sleep(pollIntervalMs);
            return null;
        }
        Optional<ReaderPool.Done<Work, Optional<ConvertedRead<RowRecord>>>> done = pool.take();
        if (done.isEmpty()) {
            return null; // stopped
        }
        handling = done.get().pick();
        return send(handling.policy, handling.item, done.get().result());
    }

    // Picks by priority until every reader has a unit. A unit read alone (known to exceed W, or a
    // postponed tile) waits until the pool is empty, and nothing is picked while it is read.
    private void fill() {
        while (!pool.isFull() && pool.picks().stream().noneMatch(w -> w.alone)) {
            Optional<Work> next = next();
            if (next.isEmpty()) {
                return;
            }
            Work work = next.get();
            if (work.alone && !pool.isEmpty()) {
                work.release();
                return;
            }
            Coverage coverage = work.policy.coverage();
            Supplier<ReadUnit> units = work.policy.readUnits(work.item);
            if (!pool.submit(work, () -> readCovered(coverage, units))) {
                work.release(); // stopped
                return;
            }
        }
    }

    // Nothing read but not returned is used: the units in flight and the one being sent go back.
    private void rollBack() {
        for (Work work : pool.discard()) {
            work.release();
        }
        if (handling != null) {
            handling.release();
            handling = null;
        }
    }

    private List<SourceRecord> send(
            UnitPolicy policy, WorkItem item, Optional<ConvertedRead<RowRecord>> read)
            throws InterruptedException {
        if (read.isEmpty()) {
            policy.abandon(item);
            handling = null;
            // units already read go on at once; only an empty pool waits before parts are listed
            // again
            if (pool.isEmpty()) {
                sleeper.sleep(COVERAGE_RETRY_MS);
            }
            return null;
        }
        ConvertedRead<RowRecord> result = read.get();
        events.unitRead(item.kind().name(), result.rows().size());
        int rows = result.rows().size();
        Commit commit = policy.commit(item, rows);
        List<Plan> carry =
                commit.kind() == Commit.Kind.TILE ? sweeps.toCarry(commit.plan()) : List.of();
        UnitOffsets unitOffsets = new UnitOffsets(table, commit, carry);
        boolean tooFew = rows > 0 && rows < unitOffsets.recordsNeeded();
        if (tooFew && commit.kind() == Commit.Kind.SLICE) {
            // too short to name its block in the slot entry as well: another slice goes first
            policy.postpone(item);
            handling = null;
            return null;
        }
        boolean waitsForCarrier =
                rows > 0 && commit.kind() == Commit.Kind.TILE && !sweeps.mayCommit(commit.plan());
        if (tooFew || waitsForCarrier) {
            if (!sweeps.committedSince(commit.plan())) {
                postpone(policy, item, commit.plan(), tooFew ? rows : -1, carry.size());
                return null;
            }
            carry = List.of();
            unitOffsets = new UnitOffsets(table, commit, carry);
        }
        List<SourceRecord> batch = build(result, unitOffsets);
        if (!batch.isEmpty()) {
            transactions.commitTransaction(batch.get(batch.size() - 1));
            events.sent(batch.size(), batch.size());
        }
        // a unit without rows commits nothing; a restart reads it again, which is harmless
        policy.completed(item);
        handling = null;
        if (commit.kind() == Commit.Kind.TILE) {
            events.tileDone();
        }
        postponed.remove(item);
        if (!batch.isEmpty() && !carry.isEmpty()) {
            sweeps.carried(commit.plan());
        }
        return batch.isEmpty() ? null : batch;
    }

    // A tile that can't commit before its sweep's plans are waits until they are: it read too few
    // rows to carry them ({@code rows}), or another task carries them (-1). Meanwhile every other
    // unit is picked before it, whatever its priority; the task waits a poll interval only once
    // nothing else is left to read.
    private void postpone(UnitPolicy policy, WorkItem item, Plan plan, int rows, int plans)
            throws InterruptedException {
        boolean first = loggedSweeps.add(plan.partition() + "/" + plan.sweep());
        if (first && rows < 0) {
            LOG.info(
                    "{} waits until the task that carries the plans of its sweep commits them",
                    item);
        } else if (first) {
            LOG.warn(
                    "{} read {} rows, too few to carry the {} plans of its sweep; it waits until a"
                            + " larger unit commits them",
                    item,
                    rows,
                    plans);
        }
        policy.postpone(item);
        handling = null;
        postponed.add(item, plan);
        if (pool.isEmpty() && onlyPostponedLeft()) {
            sleeper.sleep(pollIntervalMs);
        }
    }

    // looks at the next pick and gives it back
    private boolean onlyPostponedLeft() {
        Optional<Work> next = next();
        next.ifPresent(Work::release);
        return next.isEmpty();
    }

    /** Connect reports a record that a transform dropped (no metadata). */
    public void dropped(SourceRecord record) {
        dropped = String.valueOf(record.headers().lastWithName(RecordBuilder.ID_HEADER).value());
    }

    // after fencing: the offsets are final, so done tiles are skipped and a stale plan is found
    // incremental: nothing is sent until the start entry is committed; task 0 sends it once
    private Optional<StartSet> startSet() {
        Map<String, Object> key = OffsetKeys.start(table);
        Map<String, Object> value = offsets.offset(key);
        return value == null ? Optional.empty() : Optional.of(OffsetCodec.decodeStart(key, value));
    }

    private List<SourceRecord> startEntry() throws InterruptedException {
        if (assignment.taskId() != 0 || startSent) {
            sleeper.sleep(pollIntervalMs);
            return null;
        }
        Map<String, IntervalSet> present = new HashMap<>();
        for (Part part : metadata.activeParts()) {
            present.merge(
                    part.partitionId(),
                    IntervalSet.range(part.minBlock(), part.maxBlock()),
                    IntervalSet::union);
        }
        SourceRecord record = StartRecord.of(table, controlTopic, StartSet.of(present), epoch);
        transactions.commitTransaction(record);
        events.sent(0, 1);
        startSent = true;
        return List.of(record);
    }

    private void start(StartSet startSet) {
        OffsetsView view = OffsetStore.read(offsets, table, assignment);
        sweeps = new SweepCarry(table, assignment, view, offsets);
        postponed = new PostponedTiles(sweeps, clock::millis, pollIntervalMs);
        if (!view.mismatches().isEmpty()) {
            staleBecause("this task's plans differ from the committed ones", view.mismatches());
        }
        Map<String, List<SlotProgress>> delivered = new HashMap<>();
        for (String partition : assignment.closedSets().keySet()) {
            delivered.put(partition, OffsetStore.slots(offsets, table, partition));
        }
        List<Part> activeParts = roundsPossible ? metadata.activeParts() : List.of();
        if (slots && !incremental) {
            ClosedSetCheck.unknownSweeps(offsets, table, assignment, activeParts)
                    .ifPresent(
                            why ->
                                    staleBecause(
                                            "this task's config lacks a committed snapshot", why));
        }
        ClosedSetCheck.unknownRounds(offsets, table, assignment, activeParts)
                .ifPresent(
                        why ->
                                staleBecause(
                                        "this task's config lacks a committed catch-up round",
                                        why));
        ClosedSetCheck.stale(assignment, view, delivered)
                .ifPresent(
                        why ->
                                staleBecause(
                                        "this task's closed sets hold blocks the slots delivered",
                                        why));
        List<UnitRef> pending =
                assignment.units().stream()
                        .filter(unit -> !view.done(unit))
                        .collect(Collectors.toList());
        events.tiles(assignment.units().size(), assignment.units().size() - pending.size());
        Optional<SlotSources> slotSources =
                slots ? Optional.of(slotSources(startSet, delivered)) : Optional.empty();
        List<UnitPolicy> forTask =
                new ArrayList<>(
                        TilePolicies.forTask(
                                pending, metadata::activeParts, sweeps::awaitsCarrier));
        slotSources.ifPresent(sources -> forTask.addAll(SlotPolicies.forTask(sources)));
        policies = UnitPolicies.of(forTask);
    }

    private void staleBecause(String what, Object why) {
        stale = true;
        events.stale(what + ": " + why);
        LOG.warn("{}, so it sends nothing until the connector plans again: {}", what, why);
    }

    // every plan's closed set belongs to the tiles, the start set to nobody, the rest to slots
    private SlotSources slotSources(StartSet startSet, Map<String, List<SlotProgress>> delivered) {
        Map<String, IntervalSet> closed = new HashMap<>(startSet.blocksByPartition());
        assignment.closedSets().forEach((p, blocks) -> closed.merge(p, blocks, IntervalSet::union));
        Function<String, IntervalSet> closedSets =
                partition -> closed.getOrDefault(partition, IntervalSet.empty());
        book =
                new SlotBook(
                        (partition, slot) ->
                                delivered.containsKey(partition)
                                        ? delivered.get(partition).get(slot)
                                        : OffsetStore.slot(offsets, table, partition, slot));
        return new SlotSources(
                assignment.slots(),
                SlotBacklog.reporting(
                        metadata::activeParts, assignment.slots(), closedSets, book, events),
                closedSets,
                book,
                clock::millis,
                pollIntervalMs,
                maxRows,
                guards.fingerprintsSlots(),
                new TaskSlices(table, metadata, offsets, guards));
    }

    // as delivered so far, for the block-reuse check; nothing before the slots are loaded
    private List<SlotProgress> slotProgress(List<Part> parts) {
        if (book == null) {
            return List.of();
        }
        List<SlotProgress> progress = new ArrayList<>();
        parts.stream()
                .map(Part::partitionId)
                .distinct()
                .forEach(p -> assignment.slots().forEach(s -> progress.add(book.progress(p, s))));
        return progress;
    }

    // Hands the unit out by priority; it goes back with Work.release unless it is read and sent.
    // A postponed tile not ready to be read again is passed over, so it holds up no unit behind
    // it, merged-away ones included; the tiles passed over go back at once.
    private Optional<Work> next() {
        List<Work> passedOver = new ArrayList<>();
        try {
            for (UnitPolicy policy : policies.byPriority()) {
                for (Optional<WorkItem> item = policy.next();
                        item.isPresent();
                        item = policy.next()) {
                    WorkItem picked = item.get();
                    if (!postponed.ready(picked)) {
                        passedOver.add(new Work(policy, picked, true));
                        continue;
                    }
                    boolean alone =
                            postponed.contains(picked) || policy.expectedRows(picked) > maxRows;
                    return Optional.of(new Work(policy, picked, alone));
                }
            }
            return Optional.empty();
        } finally {
            passedOver.forEach(Work::release);
        }
    }

    // Coverage is retried, never assumed: a block counts only when a read's own parts cover it.
    // A part read by name that is missing won't come back under that name, so its unit is given
    // up instead (empty), and its blocks are found again in the part that holds them now. A tile
    // that names its parts names them anew at each attempt. Runs on a reader thread, which converts
    // the rows as they stream in; an attempt that isn't complete drops them.
    private Optional<ConvertedRead<RowRecord>> readCovered(
            Coverage coverage, Supplier<ReadUnit> units) throws InterruptedException {
        long deadline = clock.millis() + coverageTimeoutMs;
        while (true) {
            ReadUnit unit = units.get();
            ConvertedRead<RowRecord> result = retries.get(() -> reads.read(unit, records::convert));
            if (result.isComplete()) {
                return Optional.of(result);
            }
            if (coverage == Coverage.OWN_PART) {
                LOG.info(
                        "{} isn't there any more (blocks {} not covered); its blocks are looked"
                                + " for again",
                        unit,
                        result.missing());
                return Optional.empty();
            }
            if (clock.millis() >= deadline) {
                throw new IncompleteReadException(
                        "blocks "
                                + result.missing()
                                + " of "
                                + unit
                                + " still not covered after "
                                + coverageTimeoutMs
                                + " ms");
            }
            sleeper.sleep(COVERAGE_RETRY_MS);
        }
    }

    private List<SourceRecord> build(ConvertedRead<RowRecord> result, UnitOffsets unitOffsets) {
        List<RowRecord> rows = result.rows();
        long readAt = clock.millis();
        List<SourceRecord> batch = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            batch.add(
                    rows.get(i)
                            .toRecord(
                                    unitOffsets.partition(i, rows.size()),
                                    unitOffsets.offset(i, rows.size()),
                                    readAt));
        }
        return batch;
    }

    private static final class Work {
        final UnitPolicy policy;
        final WorkItem item;
        // read with no other unit in flight
        final boolean alone;

        Work(UnitPolicy policy, WorkItem item, boolean alone) {
            this.policy = policy;
            this.item = item;
            this.alone = alone;
        }

        void release() {
            policy.release(item);
        }
    }
}
