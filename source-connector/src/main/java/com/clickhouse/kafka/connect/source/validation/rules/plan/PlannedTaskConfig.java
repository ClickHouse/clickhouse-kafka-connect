package com.clickhouse.kafka.connect.source.validation.rules.plan;

/** A task config about to be handed to Connect, with the size the config topic takes. */
public final class PlannedTaskConfig {

    private final int taskId;
    private final int tasks;
    private final long recordBytes;
    private final long maxRecordBytes;

    /**
     * @param tasks how many task configs are handed out
     * @param recordBytes its size as Connect writes it to the config topic
     * @param maxRecordBytes the most a config record may take
     */
    public PlannedTaskConfig(int taskId, int tasks, long recordBytes, long maxRecordBytes) {
        this.taskId = taskId;
        this.tasks = tasks;
        this.recordBytes = recordBytes;
        this.maxRecordBytes = maxRecordBytes;
    }

    int taskId() {
        return taskId;
    }

    int tasks() {
        return tasks;
    }

    long recordBytes() {
        return recordBytes;
    }

    long maxRecordBytes() {
        return maxRecordBytes;
    }
}
