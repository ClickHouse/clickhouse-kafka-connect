package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetEntries;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** What a started connector works with; closing it closes the connection. */
public final class ConnectorParts implements AutoCloseable {

    private final SourceConfig config;
    private final MetadataSource metadata;
    private final OffsetStorageReader offsets;
    private final Validators validators;
    private final Runnable closeConnection;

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

    /** One config per task: the connector's settings plus its units and their plans. */
    public List<Map<String, String>> taskConfigs(Map<String, String> props, int maxTasks) {
        boolean slots = config.mode() != Mode.SNAPSHOT;
        List<Plan> plans =
                config.mode() == Mode.INCREMENTAL
                        ? List.of()
                        : new SnapshotPlanning(
                                        metadata,
                                        new PlanAdoption(table(), offsets, Thread::sleep),
                                        validators,
                                        config.maxRowsPerTransaction(),
                                        partition ->
                                                slots
                                                        ? OffsetStore.slots(
                                                                offsets, table(), partition)
                                                        : List.of())
                                .plans();
        List<Map<String, String>> configs = new ArrayList<>();
        for (TaskAssignment task : TaskAssigner.assign(plans, maxTasks, slots)) {
            configs.add(TaskConfigs.encode(props, task));
        }
        return configs;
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
