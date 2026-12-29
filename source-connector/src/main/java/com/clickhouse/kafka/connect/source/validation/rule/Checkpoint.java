package com.clickhouse.kafka.connect.source.validation.rule;

/**
 * Where in Kafka Connect's flow a rule runs. Only the Connect callbacks and the poll loop run them.
 */
public enum Checkpoint {
    ON_VALIDATE,
    ON_START,
    ON_TASK_CONFIGS,
    BEFORE_READ,
    AFTER_READ,
    PER_ROW,
    EACH_POLL
}
