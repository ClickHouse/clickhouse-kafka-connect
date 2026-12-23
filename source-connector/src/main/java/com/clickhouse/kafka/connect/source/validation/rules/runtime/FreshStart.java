package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import java.util.Objects;
import java.util.OptionalLong;

/** What the connector finds at start about its own past: its offsets and its topics. */
public final class FreshStart {

    private final String topic;
    private final long epoch;
    private final OptionalLong latestEpochInTopics;
    private final boolean progressCommitted;

    /**
     * @param epoch the configured epoch
     * @param latestEpochInTopics the highest epoch of the connector's records at the end of its
     *     topics, if it found any
     * @param progressCommitted whether the offsets hold any committed progress of the table
     */
    public FreshStart(
            String topic, long epoch, OptionalLong latestEpochInTopics, boolean progressCommitted) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.epoch = epoch;
        this.latestEpochInTopics = Objects.requireNonNull(latestEpochInTopics);
        this.progressCommitted = progressCommitted;
    }

    public String topic() {
        return topic;
    }

    public long epoch() {
        return epoch;
    }

    public OptionalLong latestEpochInTopics() {
        return latestEpochInTopics;
    }

    public boolean progressCommitted() {
        return progressCommitted;
    }
}
