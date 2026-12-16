package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseUnitSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;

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
    public static TaskParts create(SourceConfig config) {
        Validators validators = ConnectorFactory.validators();
        ClickHouseConnection connection = ClickHouseConnection.open(config);
        try {
            TableSnapshot table = new ClickHouseMetadata(connection, config).snapshot();
            Enforcer.atStart().enforce(new Checkpoints(validators).table(table));
            TableInfo info = table.table().orElseThrow();
            // one shape for the reader and the builder, so values and schema fields line up
            ReadShape shape = ReadShape.of(table.columns());
            UnitSource reads =
                    Validated.unitSource(
                            ClickHouseUnitSource.open(
                                    connection, config, shape, info, Validated.reads(validators)),
                            validators,
                            info.sortingKeyExpressions());
            RecordBuilder records =
                    new RecordBuilder(
                            config, shape, ConverterChain.builtIn(BuiltInConverters.of(config)));
            return new TaskParts(connection, reads, records);
        } catch (RuntimeException e) {
            connection.close();
            throw e;
        }
    }
}
