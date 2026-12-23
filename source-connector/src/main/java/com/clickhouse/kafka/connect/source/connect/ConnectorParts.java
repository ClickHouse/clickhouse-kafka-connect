package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetEntries;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.planning.PlanStatus;
import com.clickhouse.kafka.connect.source.connect.planning.TaskConfigPlanner;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** What a started connector works with; closing it closes the connection. */
public final class ConnectorParts implements AutoCloseable {

    private final Runnable closeConnection;
    private final TaskConfigPlanner planner;

    private ConnectorParts(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Validators validators,
            Runnable closeConnection,
            LongSupplier clock) {
        this.closeConnection = closeConnection;
        this.planner = new TaskConfigPlanner(config, metadata, offsets, validators, clock);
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
        ConverterChain converters = ConnectorFactory.converters(config);
        new Checkpoints(validators).requireTable(metadata.snapshot(), converters, config);
        return new ConnectorParts(config, metadata, offsets, validators, closeConnection, clock);
    }

    /**
     * One config per task, as {@link TaskConfigPlanner#taskConfigs} plans them.
     *
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException if a task's config
     *     would be too large for the Connect config topic, naming the settings that fix it
     * @throws com.clickhouse.kafka.connect.source.error.IdentityConflictException if a committed
     *     round holds blocks that were also delivered otherwise
     */
    public List<Map<String, String>> taskConfigs(Map<String, String> props, int maxTasks) {
        return planner.taskConfigs(props, maxTasks);
    }

    /**
     * The check of the last handed-out plans, with the generation it checked, as {@link
     * TaskConfigPlanner#planStatus}.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable
     */
    public PlanStatus planStatus() {
        return planner.planStatus();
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

    @Override
    public void close() {
        closeConnection.run();
    }
}
