package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.error.DroppedRecordException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.model.TaskEvents;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.task.unit.Coverage;
import com.clickhouse.kafka.connect.source.task.unit.SlotBook;
import com.clickhouse.kafka.connect.source.task.unit.SlotSources;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicies;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import com.clickhouse.kafka.connect.source.util.Sleeper;
import dev.failsafe.FailsafeExecutor;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One task's poll loop (hld-v4 §6 D4): each {@code poll()} reads one unit whole, proves its
 * coverage, and hands its records to Connect as one transaction, ended at its last record. Progress
 * lives in memory and in the offsets the records carry; nothing is promoted until the batch is
 * returned.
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
    private final FailsafeExecutor<ReadResult> retries;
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
    private final Set<WorkItem> postponed = new HashSet<>();
    private final Set<String> loggedSweeps = new HashSet<>();
    private volatile String dropped;

    public TaskLoop(
            SourceConfig config,
            TaskAssignment assignment,
            UnitSource reads,
            RecordBuilder records,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            RuntimeGuards guards,
            TransactionContext transactions,
            FailsafeExecutor<ReadResult> retries,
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
    public TaskLoop(
            SourceConfig config,
            TaskAssignment assignment,
            UnitSource reads,
            RecordBuilder records,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            RuntimeGuards guards,
            TransactionContext transactions,
            FailsafeExecutor<ReadResult> retries,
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
        this.controlTopic = config.topic() + StartRecord.CONTROL_TOPIC_SUFFIX;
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
    }

    /**
     * @return the records of one unit, or {@code null} when there's nothing to send
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException to stop the task
     */
    public List<SourceRecord> poll() throws InterruptedException {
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
        Optional<Work> next = stale ? Optional.empty() : next();
        if (next.isEmpty()) {
            sleeper.sleep(pollIntervalMs);
            return null;
        }
        UnitPolicy policy = next.get().policy;
        WorkItem item = next.get().item;
        Optional<ReadResult> read = readCovered(policy, item);
        if (read.isEmpty()) {
            policy.abandon(item);
            sleeper.sleep(COVERAGE_RETRY_MS);
            return null;
        }
        ReadResult result = read.get();
        events.unitRead(item.kind().name(), result.rows().size());
        Commit commit = policy.commit(item, result);
        List<Plan> carry =
                commit.kind() == Commit.Kind.TILE ? sweeps.toCarry(commit.plan()) : List.of();
        UnitOffsets unitOffsets = new UnitOffsets(table, commit, carry);
        int rows = result.rows().size();
        boolean tooFew = rows > 0 && rows < unitOffsets.recordsNeeded();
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
        if (commit.kind() == Commit.Kind.TILE) {
            events.tileDone();
        }
        postponed.remove(item);
        if (!batch.isEmpty() && !carry.isEmpty()) {
            sweeps.carried(commit.plan());
        }
        return batch.isEmpty() ? null : batch;
    }

    // A tile that can't commit before its sweep's plans are goes behind the others: it read too
    // few rows to carry them ({@code rows}), or another task carries them (-1). The task waits a
    // poll interval only once every unit still to read is such a tile, so the others aren't held
    // up.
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
        postponed.add(item);
        Optional<Work> next = next();
        if (next.isEmpty() || postponed.contains(next.get().item)) {
            sleeper.sleep(pollIntervalMs);
        }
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
        policies =
                UnitPolicies.forTask(
                        pending,
                        metadata::activeParts,
                        slots ? Optional.of(slotSources(startSet, delivered)) : Optional.empty());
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
                guards.fingerprintsSlots());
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

    private Optional<Work> next() {
        for (UnitPolicy policy : policies.byPriority()) {
            Optional<WorkItem> item = policy.next();
            if (item.isPresent()) {
                return Optional.of(new Work(policy, item.get()));
            }
        }
        return Optional.empty();
    }

    // Coverage is retried, never assumed: a block counts only when a read's own parts cover it.
    // A part read by name that is missing won't come back under that name, so its unit is given
    // up instead (empty), and its blocks are found again in the part that holds them now. A tile
    // that names its parts names them anew at each attempt.
    private Optional<ReadResult> readCovered(UnitPolicy policy, WorkItem item)
            throws InterruptedException {
        long deadline = clock.millis() + coverageTimeoutMs;
        while (true) {
            ReadUnit unit = policy.readUnit(item);
            ReadResult result = retries.get(() -> reads.read(unit));
            if (result.isComplete()) {
                return Optional.of(result);
            }
            if (policy.coverage() == Coverage.OWN_PART) {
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

    private List<SourceRecord> build(ReadResult result, UnitOffsets unitOffsets) {
        List<ReadRow> rows = result.rows();
        long readAt = clock.millis();
        List<SourceRecord> batch = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            batch.add(
                    records.build(
                            rows.get(i),
                            unitOffsets.partition(i, rows.size()),
                            unitOffsets.offset(i, rows.size()),
                            readAt));
        }
        return batch;
    }

    private static final class Work {
        final UnitPolicy policy;
        final WorkItem item;

        Work(UnitPolicy policy, WorkItem item) {
            this.policy = policy;
            this.item = item;
        }
    }
}
