package com.clickhouse.kafka.connect.source.model.port;

import java.util.ArrayList;
import java.util.List;

/** Keeps every event as one line, in order, for tests to compare. */
public final class RecordedEvents implements TaskEvents {

    private final List<String> lines = new ArrayList<>();

    public List<String> lines() {
        return List.copyOf(lines);
    }

    /** The lines that start with {@code event}. */
    public List<String> of(String event) {
        List<String> matching = new ArrayList<>();
        for (String line : lines) {
            if (line.startsWith(event + " ") || line.equals(event)) {
                matching.add(line);
            }
        }
        return matching;
    }

    @Override
    public synchronized void unitRead(String unitKind, long rows) {
        lines.add("unitRead " + unitKind + " " + rows);
    }

    @Override
    public synchronized void sent(long rows, long records) {
        lines.add("sent " + rows + " " + records);
    }

    @Override
    public synchronized void violation(String ruleId) {
        lines.add("violation " + ruleId);
    }

    @Override
    public synchronized void tiles(long assigned, long done) {
        lines.add("tiles " + assigned + " " + done);
    }

    @Override
    public synchronized void tileDone() {
        lines.add("tileDone");
    }

    @Override
    public synchronized void backlog(
            String partition, long undeliveredBlocks, long oldestUndeliveredBlock) {
        lines.add("backlog " + partition + " " + undeliveredBlocks + " " + oldestUndeliveredBlock);
    }

    @Override
    public synchronized void stale(String why) {
        lines.add("stale");
    }
}
