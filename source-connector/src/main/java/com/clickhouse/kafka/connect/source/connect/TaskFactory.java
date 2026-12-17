package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseUnitSource;
import com.clickhouse.kafka.connect.source.clickhouse.PartLogSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.TaskEvents;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.util.ReadRetries;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.time.Clock;
import java.util.Map;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.source.TransactionContext;

/** Builds a task's objects once, at start, and hands each its collaborators. */
public final class TaskFactory {

    private TaskFactory() {}

    /**
     * The task's poll loop, over the parts {@link #create} built.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if the config's
     *     assignment can't be read
     */
    public static TaskLoop loop(
            SourceConfig config,
            Map<String, String> props,
            TaskParts parts,
            SourceTaskContext context,
            TransactionContext transactions) {
        return loop(config, props, parts, context, transactions, TaskEvents.NONE);
    }

    /** As {@link #loop(SourceConfig, Map, TaskParts, SourceTaskContext, TransactionContext)}. */
    public static TaskLoop loop(
            SourceConfig config,
            Map<String, String> props,
            TaskParts parts,
            SourceTaskContext context,
            TransactionContext transactions,
            TaskEvents events) {
        // the guards' cycle is retried as a whole, so they read the metadata as it is
        return new TaskLoop(
                config,
                TaskConfigs.decode(props),
                parts.reads(),
                parts.records(),
                RetriedMetadata.of(
                        parts.metadata(),
                        ReadRetries.executor(
                                config.transientRetryTimeoutMs(), SourceConnectorException.class)),
                context.offsetStorageReader(),
                RuntimeGuards.of(
                        config,
                        ConnectorFactory.validators(),
                        parts.metadata(),
                        parts.history(),
                        parts.tableAtStart(),
                        parts.serverVersion(),
                        ReadRetries.executor(
                                config.transientRetryTimeoutMs(), SourceConnectorException.class),
                        Clock.systemUTC()),
                transactions,
                ReadRetries.executor(
                        config.transientRetryTimeoutMs(), SourceConnectorException.class),
                Clock.systemUTC(),
                Thread::sleep,
                events);
    }

    /**
     * Opens the connection and checks the table again: it may have changed since the connector
     * checked it.
     *
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException listing every
     *     problem the table has now
     */
    public static TaskParts create(SourceConfig config) {
        return create(config, TaskEvents.NONE);
    }

    /** As {@link #create(SourceConfig)}, reporting the checks' problems to {@code events}. */
    public static TaskParts create(SourceConfig config, TaskEvents events) {
        Validators validators = ConnectorFactory.validators();
        ClickHouseConnection connection = ClickHouseConnection.open(config);
        try {
            ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
            TableSnapshot table = metadata.snapshot();
            ConverterChain converters = ConnectorFactory.converters(config);
            Enforcer.atStart(events)
                    .enforce(
                            new Checkpoints(validators)
                                    .table(table, RecordFormat.of(converters, config)));
            TableInfo info = table.table().orElseThrow();
            // one shape for the reader and the builder, so values and schema fields line up
            ReadShape shape = ReadShape.of(table.columns());
            UnitSource reads =
                    ClickHouseUnitSource.open(
                            connection,
                            config,
                            shape,
                            info,
                            Validated.reads(validators, info.sortingKeyExpressions(), events));
            RecordBuilder records = new RecordBuilder(config, shape, converters);
            return new TaskParts(
                    connection,
                    reads,
                    records,
                    metadata,
                    PartLogSource.open(connection, config),
                    info,
                    connection.serverVersion());
        } catch (RuntimeException e) {
            connection.close();
            throw e;
        }
    }
}
