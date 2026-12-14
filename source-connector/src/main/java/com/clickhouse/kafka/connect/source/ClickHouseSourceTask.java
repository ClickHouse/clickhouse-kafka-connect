package com.clickhouse.kafka.connect.source;

import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Reads the units of work assigned to it and sends their rows. */
public final class ClickHouseSourceTask extends SourceTask {

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    @Override
    public void start(Map<String, String> props) {}

    @Override
    public List<SourceRecord> poll() {
        return null;
    }

    @Override
    public void stop() {}
}
