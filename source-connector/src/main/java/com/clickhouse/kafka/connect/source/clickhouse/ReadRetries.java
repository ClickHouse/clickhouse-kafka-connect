package com.clickhouse.kafka.connect.source.clickhouse;

import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeExecutor;
import dev.failsafe.RetryPolicy;
import dev.failsafe.RetryPolicyBuilder;
import java.time.Duration;

/**
 * How a ClickHouse read that failed for a temporary reason is retried: exponential backoff with
 * jitter, for at most {@code transient.retry.timeout.ms}. The server's memory limit gets its own
 * short budget, then fails the task. A stop and any other failure are never retried.
 */
public final class ReadRetries {

    static final Duration FIRST_DELAY = Duration.ofMillis(500);
    static final Duration MAX_DELAY = Duration.ofSeconds(30);

    static final int MEMORY_LIMIT_RETRIES = 3;
    private static final Duration MEMORY_FIRST_DELAY = Duration.ofSeconds(1);
    private static final Duration MEMORY_MAX_DELAY = Duration.ofSeconds(10);

    private ReadRetries() {}

    /**
     * Runs reads with both budgets: temporary failures and the memory limit.
     *
     * @param totalMs how long to keep retrying temporary failures; -1 retries forever
     * @param stops failures never retried, whatever they wrap; the task passes {@code
     *     SourceConnectorException.class}
     */
    public static <T> Retries<T> executor(long totalMs, Class<? extends Throwable> stops) {
        return new Retries<>(
                executor(
                        policy(FIRST_DELAY, MAX_DELAY, stops, totalMs),
                        memoryLimit(MEMORY_FIRST_DELAY, MEMORY_MAX_DELAY, stops)));
    }

    // the policy for temporary failures alone; callers use executor(...)
    static <T> RetryPolicy<T> of(long totalMs, Class<? extends Throwable> stops) {
        return policy(FIRST_DELAY, MAX_DELAY, stops, totalMs);
    }

    // The two policies handle disjoint failures, so their order doesn't matter.
    static <T> FailsafeExecutor<T> executor(RetryPolicy<T> transients, RetryPolicy<T> memoryLimit) {
        return Failsafe.with(transients, memoryLimit);
    }

    static <T> RetryPolicy<T> memoryLimit(
            Duration firstDelay, Duration maxDelay, Class<? extends Throwable> stops) {
        return RetryPolicy.<T>builder()
                .handleIf((Throwable e) -> TransientErrors.isMemoryLimit(e, stops))
                .withBackoff(firstDelay, maxDelay)
                .withMaxRetries(MEMORY_LIMIT_RETRIES)
                .build();
    }

    static <T> RetryPolicy<T> policy(
            Duration firstDelay,
            Duration maxDelay,
            Class<? extends Throwable> stops,
            long totalMs) {
        RetryPolicyBuilder<T> builder =
                RetryPolicy.<T>builder()
                        .handleIf((Throwable e) -> TransientErrors.isTransient(e, stops))
                        .withBackoff(firstDelay, maxDelay)
                        .withJitter(0.1)
                        .withMaxRetries(-1);
        if (totalMs != -1) {
            builder.withMaxDuration(Duration.ofMillis(totalMs));
        }
        return builder.build();
    }
}
