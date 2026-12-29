package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.KafkaPublishedRecords;
import com.clickhouse.kafka.connect.source.connect.guard.TotalLossCheck;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** Builds the connector's objects: the checks Connect's callbacks run. */
public final class ConnectorFactory {

    private ConnectorFactory() {}

    /** The validators the connector and its tasks run; user rules are added here. */
    static Validators validators() {
        return Validators.builtIn();
    }

    /** The converters that give each column its Connect schema; user converters are added here. */
    public static ConverterChain converters(SourceConfig config) {
        return ConverterChain.builtIn(BuiltInConverters.of(config));
    }

    /**
     * Opens the connection, checks the table at {@code start()} and, with the tripwire on, that the
     * offsets weren't lost.
     */
    public static ConnectorParts create(SourceConfig config, OffsetStorageReader offsets) {
        ClickHouseConnection connection = ClickHouseConnection.open(config);
        try {
            ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
            ConnectorParts parts = ConnectorParts.of(config, metadata, offsets, connection::close);
            KafkaPublishedRecords.of(config)
                    .ifPresent(
                            published ->
                                    TotalLossCheck.atStart(
                                            config,
                                            validators(),
                                            metadata,
                                            offsets,
                                            published,
                                            Thread::sleep));
            return parts;
        } catch (RuntimeException e) {
            connection.close();
            throw e;
        }
    }

    /** For {@code validate()} and {@code start()}, which Connect may call on a fresh instance. */
    private static Checkpoints checkpoints() {
        return new Checkpoints(validators());
    }

    /**
     * {@code start()}: the Connect settings and each transform, enforced at start.
     *
     * @param workerVersion the Kafka version of the worker
     */
    public static void requireSettings(Map<String, String> props, String workerVersion) {
        checkpoints().requireSettings(props, workerVersion);
    }

    /**
     * {@code validate()}: the blocking problems of the settings by the setting they're shown
     * against; warnings are logged.
     *
     * @param workerVersion the Kafka version of the worker
     */
    public static Map<String, List<String>> settingErrors(
            Map<String, String> props, String workerVersion) {
        return checkpoints().settingErrors(props, workerVersion);
    }

    /** Whether the settings let the connector end each transaction itself, as it must. */
    public static boolean definesTransactionBoundaries(Map<String, String> props) {
        return Checkpoints.definesTransactionBoundaries(props);
    }
}
