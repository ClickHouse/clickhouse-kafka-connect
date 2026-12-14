package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

/** Streams the rows inserted into one ClickHouse table to Kafka, exactly once. */
public final class ClickHouseSourceConnector extends SourceConnector {

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    @Override
    public void start(Map<String, String> props) {}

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
    public ConfigDef config() {
        return SourceConfig.CONFIG_DEF;
    }
}
