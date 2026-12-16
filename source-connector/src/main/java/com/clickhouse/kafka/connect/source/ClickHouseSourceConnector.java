package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.validation.rules.config.ExactlyOnceSettings;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;

/** Streams the rows inserted into one ClickHouse table to Kafka, exactly once. */
public final class ClickHouseSourceConnector extends SourceConnector {

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        new SourceConfig(props);
        // A stored config can reach start() without validate(), e.g. after an upgrade.
        Map<String, List<String>> errors =
                ExactlyOnceSettings.errors(props, AppInfoParser.getVersion());
        if (!errors.isEmpty()) {
            throw new ConnectException(
                    errors.values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.joining("; ")));
        }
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
        ExactlyOnceSettings.errors(props, AppInfoParser.getVersion())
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
    public ConfigDef config() {
        return SourceConfig.CONFIG_DEF;
    }
}
