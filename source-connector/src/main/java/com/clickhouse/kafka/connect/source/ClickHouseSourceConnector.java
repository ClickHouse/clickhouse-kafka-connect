package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConfigRules;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;

/** Streams the rows inserted into one ClickHouse table to Kafka, exactly once. */
public final class ClickHouseSourceConnector extends SourceConnector {

    private final Checkpoints checkpoints = ConnectorFactory.checkpoints();

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        new SourceConfig(props);
        // A stored config can reach start() without validate(), e.g. after an upgrade.
        Enforcer.atStart().enforce(checkpoints.settings(props, AppInfoParser.getVersion()));
    }

    @Override
    public Class<? extends Task> taskClass() {
        return ClickHouseSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // No task starts until reading is implemented.
        return List.of();
    }

    @Override
    public void stop() {}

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
