package com.clickhouse.kafka.connect.source.util;

import dev.failsafe.RetryPolicy;
import dev.failsafe.RetryPolicyBuilder;
import java.time.Duration;

/**
 * How a ClickHouse read that failed for a temporary reason is retried: exponential backoff with
 * jitter, for at most {@code transient.retry.timeout.ms}. Other failures are never retried.
 */
public final class ReadRetries {

    static final Duration FIRST_DELAY = Duration.ofMillis(500);
    static final Duration MAX_DELAY = Duration.ofSeconds(30);

    private ReadRetries() {}

    /**
     * @param totalMs how long to keep retrying; -1 retries forever
     */
    public static <T> RetryPolicy<T> of(long totalMs) {
        return policy(FIRST_DELAY, MAX_DELAY, totalMs);
    }

    static <T> RetryPolicy<T> policy(Duration firstDelay, Duration maxDelay, long totalMs) {
        RetryPolicyBuilder<T> builder =
                RetryPolicy.<T>builder()
                        .handleIf((Throwable e) -> TransientErrors.isTransient(e))
                        .withBackoff(firstDelay, maxDelay)
                        .withJitter(0.1)
                        .withMaxRetries(-1);
        if (totalMs != -1) {
            builder.withMaxDuration(Duration.ofMillis(totalMs));
        }
        return builder.build();
    }
}
