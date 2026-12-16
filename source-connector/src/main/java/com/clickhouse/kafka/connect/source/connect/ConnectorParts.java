package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetEntries;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedTaskConfig;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** What a started connector works with; closing it closes the connection. */
public final class ConnectorParts implements AutoCloseable {

    private final SourceConfig config;
    private final MetadataSource metadata;
    private final OffsetStorageReader offsets;
    private final Validators validators;
    private final Runnable closeConnection;
    private final PlanAdoption adoption;
    // the check and the generation it checks, published together
    private volatile Handout handout;

    private final CatchUpPlanning catchUp;

    private ConnectorParts(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Validators validators,
            Runnable closeConnection,
            LongSupplier clock) {
        this.config = config;
        this.metadata = metadata;
        this.offsets = offsets;
        this.validators = validators;
        this.closeConnection = closeConnection;
        this.adoption = new PlanAdoption(table(), offsets, Thread::sleep);
        this.catchUp =
                new CatchUpPlanning(
                        config, metadata, offsets, table(), adoption, validators, clock);
        this.handout = new Handout(newCheck(List.of()), List.of(), 0);
    }

    /** Checks the table, which may have changed since {@code validate()}. */
    public static ConnectorParts of(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Runnable closeConnection) {
        return of(config, metadata, offsets, closeConnection, System::currentTimeMillis);
    }

    /**
     * @param clock the time in milliseconds, which spaces catch-up rounds
     */
    static ConnectorParts of(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Runnable closeConnection,
            LongSupplier clock) {
        Validators validators = ConnectorFactory.validators();
        RecordFormat format = RecordFormat.of(ConnectorFactory.converters(config), config);
        Enforcer.atStart().enforce(new Checkpoints(validators).table(metadata.snapshot(), format));
        return new ConnectorParts(config, metadata, offsets, validators, closeConnection, clock);
    }

    /**
     * One config per task: the connector's settings plus its units and their plans. A sweep with
     * nothing committed gets the plan handed out last, if no slot delivered into it since. With
     * slots, the catch-up rounds too: every committed one, those handed out last again, and a new
     * one for each partition whose backlog is due.
     *
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException if a task's config
     *     would be too large for the Connect config topic, naming the settings that fix it
     * @throws com.clickhouse.kafka.connect.source.error.IdentityConflictException if a committed
     *     round holds blocks that were also delivered otherwise
     */
    public List<Map<String, String>> taskConfigs(Map<String, String> props, int maxTasks) {
        boolean slots = config.mode() != Mode.SNAPSHOT;
        Handout last = handout;
        Map<String, List<SlotProgress>> read = new HashMap<>();
        Function<String, List<SlotProgress>> delivered =
                partition -> read.computeIfAbsent(partition, this::delivered);
        List<Part> activeParts = slots ? metadata.activeParts() : List.of();
        CatchUpPlanning.Rounds rounds =
                slots
                        ? catchUp.known(activeParts, last.check.handedOutRounds(), delivered)
                        : CatchUpPlanning.Rounds.none();
        List<Plan> plans =
                new ArrayList<>(
                        config.mode() == Mode.INCREMENTAL
                                ? List.of()
                                : new SnapshotPlanning(
                                                metadata,
                                                adoption,
                                                validators,
                                                config.maxRowsPerTransaction(),
                                                delivered,
                                                partition ->
                                                        last.check.handedOut(
                                                                partition, Plan.SNAPSHOT_SWEEP),
                                                rounds::closedSet)
                                        .plans());
        plans.addAll(rounds.beside(plans));
        if (slots) {
            plans.addAll(catchUp.fresh(activeParts, plans, delivered));
        }
        List<Map<String, String>> configs = new ArrayList<>();
        Map<Plan, String> hashes = new HashMap<>();
        Function<Plan, String> planHash =
                plan -> hashes.computeIfAbsent(plan, p -> StoredPlan.of(p).hash());
        for (TaskAssignment task :
                TaskAssigner.assign(plans, rounds.done(), maxTasks, slots, planHash)) {
            configs.add(TaskConfigs.encode(props, task));
        }
        requireConfigsFit(configs);
        handout = new Handout(newCheck(plans), plans, last.generation + 1);
        return configs;
    }

    private void requireConfigsFit(List<Map<String, String>> configs) {
        List<Violation> problems = new ArrayList<>();
        for (int task = 0; task < configs.size(); task++) {
            PlannedTaskConfig subject =
                    new PlannedTaskConfig(
                            task,
                            configs.size(),
                            TaskConfigs.recordBytes(configs.get(task)),
                            TaskConfigs.MAX_RECORD_BYTES);
            problems.addAll(
                    validators.get(ValidatorKey.TASK_CONFIG).validate(subject).violations());
        }
        Enforcer.atStart().enforce(ValidationReport.of(problems));
    }

    /**
     * Why the tasks need new configs for their plans, if they do: a sweep was committed under other
     * plans than those handed out, a slot delivered a block of a closed set nothing has committed
     * yet, or an active partition no plan was handed out for has committed snapshot units or a
     * committed round. Reads the offsets, and now and then the table's active parts.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable
     */
    public Optional<String> reconfigurationReason() {
        return handout.check.reconfigurationReason();
    }

    /**
     * The check of the last handed-out plans, with the generation it checked: {@link
     * #reconfigurationReason}, else, with slots, a partition whose backlog is due a catch-up round
     * (read from the table's active parts and the slots' progress at every check).
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException as {@link
     *     #reconfigurationReason}
     */
    public PlanStatus planStatus() {
        Handout checked = handout;
        Optional<String> reason = checked.check.reconfigurationReason();
        if (reason.isEmpty() && config.mode() != Mode.SNAPSHOT) {
            reason = catchUp.due(checked.plans, this::delivered);
        }
        return new PlanStatus(checked.generation, reason);
    }

    // tasks check the active partitions for a round their config lacks in any mode with slots,
    // and slot tasks for a snapshot only when tiles and slots run together
    private PlanCheck newCheck(List<Plan> plans) {
        Supplier<List<Part>> activeParts =
                config.mode() == Mode.SNAPSHOT ? List::of : metadata::activeParts;
        return new PlanCheck(
                plans,
                adoption,
                this::delivered,
                activeParts,
                config.mode() == Mode.SNAPSHOT_THEN_INCREMENTAL);
    }

    private List<SlotProgress> delivered(String partition) {
        return config.mode() == Mode.SNAPSHOT
                ? List.of()
                : OffsetStore.slots(offsets, table(), partition);
    }

    /**
     * Each entry an operator wants to store, checked as a task would read it. Needs no connection:
     * Connect may ask before {@code start()}.
     */
    public static void checkOffsets(
            SourceConfig config, Map<Map<String, ?>, Map<String, ?>> entries) {
        String table = OffsetKeys.table(config.database(), config.table());
        entries.forEach((key, value) -> OffsetEntries.check(table, key, value));
    }

    private String table() {
        return OffsetKeys.table(config.database(), config.table());
    }

    @Override
    public void close() {
        closeConnection.run();
    }

    private static final class Handout {
        final PlanCheck check;
        final List<Plan> plans;
        final int generation;

        Handout(PlanCheck check, List<Plan> plans, int generation) {
            this.check = check;
            this.plans = List.copyOf(plans);
            this.generation = generation;
        }
    }
}
