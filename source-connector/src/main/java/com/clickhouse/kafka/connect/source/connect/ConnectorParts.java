package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetEntries;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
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
    private volatile PlanCheck check;
    private final AtomicInteger generation = new AtomicInteger();

    private ConnectorParts(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Validators validators,
            Runnable closeConnection) {
        this.config = config;
        this.metadata = metadata;
        this.offsets = offsets;
        this.validators = validators;
        this.closeConnection = closeConnection;
        this.adoption = new PlanAdoption(table(), offsets, Thread::sleep);
        this.check = newCheck(List.of());
    }

    /** Checks the table, which may have changed since {@code validate()}. */
    public static ConnectorParts of(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Runnable closeConnection) {
        Validators validators = ConnectorFactory.validators();
        RecordFormat format = RecordFormat.of(ConnectorFactory.converters(config), config);
        Enforcer.atStart().enforce(new Checkpoints(validators).table(metadata.snapshot(), format));
        return new ConnectorParts(config, metadata, offsets, validators, closeConnection);
    }

    /**
     * One config per task: the connector's settings plus its units and their plans. A sweep with
     * nothing committed gets the plan handed out last, if no slot delivered into it since.
     */
    public List<Map<String, String>> taskConfigs(Map<String, String> props, int maxTasks) {
        boolean slots = config.mode() != Mode.SNAPSHOT;
        PlanCheck last = check;
        List<Plan> plans =
                config.mode() == Mode.INCREMENTAL
                        ? List.of()
                        : new SnapshotPlanning(
                                        metadata,
                                        adoption,
                                        validators,
                                        config.maxRowsPerTransaction(),
                                        this::delivered,
                                        partition -> last.handedOut(partition, Plan.SNAPSHOT_SWEEP))
                                .plans();
        List<Map<String, String>> configs = new ArrayList<>();
        for (TaskAssignment task : TaskAssigner.assign(plans, maxTasks, slots)) {
            configs.add(TaskConfigs.encode(props, task));
        }
        check = newCheck(plans);
        generation.incrementAndGet();
        return configs;
    }

    /** How many times task configs were handed out. */
    public int generation() {
        return generation.get();
    }

    /**
     * Why the tasks need new configs, if they do: a sweep was committed under other plans than
     * those handed out, a slot delivered a block of a closed set nothing has committed yet, or an
     * active partition no plan was handed out for has committed snapshot units. Reads the offsets,
     * and now and then the table's active parts.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable
     */
    public Optional<String> reconfigurationReason() {
        return check.reconfigurationReason();
    }

    // a slot task checks the active partitions for a snapshot its config lacks only when tiles and
    // slots run together, so only then does the check look for one
    private PlanCheck newCheck(List<Plan> plans) {
        Supplier<List<Part>> activeParts =
                config.mode() == Mode.SNAPSHOT_THEN_INCREMENTAL ? metadata::activeParts : List::of;
        return new PlanCheck(plans, adoption, this::delivered, activeParts);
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
}
