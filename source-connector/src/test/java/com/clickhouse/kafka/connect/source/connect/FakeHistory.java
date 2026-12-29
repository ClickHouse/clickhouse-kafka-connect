package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.port.TableHistory;
import java.util.ArrayList;
import java.util.List;

/** Logs that hold what a test puts in them, whatever the lookback; records each lookback asked. */
public final class FakeHistory implements TableHistory {

    public final List<PartEvent> partEvents = new ArrayList<>();
    public final List<LoggedStatement> statements = new ArrayList<>();
    public final List<Long> lookbacks = new ArrayList<>();
    public long uptime = 1_000_000;

    @Override
    public List<PartEvent> partEvents(long lookbackSeconds) {
        return List.copyOf(partEvents);
    }

    @Override
    public List<LoggedStatement> statements(long lookbackSeconds) {
        lookbacks.add(lookbackSeconds);
        return List.copyOf(statements);
    }

    @Override
    public long uptimeSeconds() {
        return uptime;
    }
}
