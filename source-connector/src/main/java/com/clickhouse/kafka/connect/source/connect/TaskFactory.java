package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseUnitSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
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
     * Opens the connection and checks the table again: it may have changed since the connector
     * checked it.
     *
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException listing every
     *     problem the table has now
     */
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
        return new TaskLoop(
                config,
                TaskConfigs.decode(props),
                parts.reads(),
                parts.records(),
                parts.metadata(),
                context.offsetStorageReader(),
                transactions,
                ReadRetries.executor(
                        config.transientRetryTimeoutMs(), SourceConnectorException.class),
                Clock.systemUTC(),
                Thread::sleep);
    }

    public static TaskParts create(SourceConfig config) {
        Validators validators = ConnectorFactory.validators();
        ClickHouseConnection connection = ClickHouseConnection.open(config);
        try {
            ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
            TableSnapshot table = metadata.snapshot();
            ConverterChain converters = ConnectorFactory.converters(config);
            Enforcer.atStart()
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
                            Validated.reads(validators, info.sortingKeyExpressions()));
            RecordBuilder records = new RecordBuilder(config, shape, converters);
            return new TaskParts(connection, reads, records, metadata);
        } catch (RuntimeException e) {
            connection.close();
            throw e;
        }
    }
}
