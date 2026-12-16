package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.connect.ConnectorParts;
import com.clickhouse.kafka.connect.source.connect.PlanWatch;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConfigRules;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Streams the rows inserted into one ClickHouse table to Kafka, exactly once. */
public final class ClickHouseSourceConnector extends SourceConnector {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseSourceConnector.class);

    private final Checkpoints checkpoints = ConnectorFactory.checkpoints();
    private final BiFunction<SourceConfig, OffsetStorageReader, ConnectorParts> factory;
    private Map<String, String> props;
    private ConnectorParts parts;
    private PlanWatch watch;

    public ClickHouseSourceConnector() {
        this(ConnectorFactory::create);
    }

    ClickHouseSourceConnector(
            BiFunction<SourceConfig, OffsetStorageReader, ConnectorParts> factory) {
        this.factory = factory;
    }

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        SourceConfig config = new SourceConfig(props);
        // A stored config can reach start() without validate(), e.g. after an upgrade.
        Enforcer.atStart().enforce(checkpoints.settings(props, AppInfoParser.getVersion()));
        // Connect may hand null values on; the tasks get the same settings
        this.props = new HashMap<>(props);
        this.parts = factory.apply(config, context().offsetStorageReader());
        ConnectorParts started = parts;
        this.watch =
                PlanWatch.every(
                        config.catchUpCheckIntervalMs(),
                        started::reconfigurationReason,
                        started::generation,
                        context()::requestTaskReconfiguration,
                        context()::raiseError);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return ClickHouseSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return parts.taskConfigs(props, maxTasks);
    }

    @Override
    public void stop() {
        if (watch != null) {
            watch.close();
            watch = null;
        }
        if (parts != null) {
            try {
                parts.close();
            } catch (RuntimeException e) {
                LOG.warn("closing the ClickHouse connection failed", e);
            }
            parts = null;
        }
    }

    @Override
    public boolean alterOffsets(
            Map<String, String> props, Map<Map<String, ?>, Map<String, ?>> offsets) {
        ConnectorParts.checkOffsets(new SourceConfig(props), offsets);
        return true;
    }

    @Override
    public Config validate(Map<String, String> props) {
        Config config = super.validate(props);
        Enforcer.forConfig(
                        checkpoints.settings(props, AppInfoParser.getVersion()),
                        ConfigRules::settingOf)
                .forEach(
                        (key, messages) ->
                                config.configValues()
                                        .add(
                                                new ConfigValue(
                                                        key,
                                                        props.get(key),
                                                        List.of(),
                                                        new ArrayList<>(messages))));
        return config;
    }

    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    @Override
    public ConnectorTransactionBoundaries canDefineTransactionBoundaries(
            Map<String, String> props) {
        return ConfigRules.definesTransactionBoundaries(props)
                ? ConnectorTransactionBoundaries.SUPPORTED
                : ConnectorTransactionBoundaries.UNSUPPORTED;
    }

    @Override
    public ConfigDef config() {
        return SourceConfig.CONFIG_DEF;
    }
}
