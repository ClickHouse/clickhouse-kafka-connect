package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.client.api.ServerException;
import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeException;
import dev.failsafe.FailsafeExecutor;
import dev.failsafe.RetryPolicy;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReadRetriesTest {

    private static final Duration SHORT = Duration.ofMillis(1);

    private static final class Stop extends RuntimeException {
        Stop(Throwable cause) {
            super("stop", cause);
        }
    }

    private static final Class<Stop> STOP = Stop.class;

    private static <T> FailsafeExecutor<T> executor(long totalMs) {
        return ReadRetries.executor(
                ReadRetries.policy(SHORT, SHORT.multipliedBy(2), STOP, totalMs),
                ReadRetries.memoryLimit(SHORT, SHORT.multipliedBy(2), STOP));
    }

    private static ServerException memoryLimit() {
        return new ServerException(
                241, "Memory limit (total) exceeded: max_memory_usage", 500, "q");
    }

    @Test
    void productionExecutorRetriesAMemoryLimitAndATemporaryFailure() {
        AtomicInteger calls = new AtomicInteger();
        String result =
                ReadRetries.<String>executor(-1, STOP)
                        .get(
                                () -> {
                                    int call = calls.incrementAndGet();
                                    if (call == 1) {
                                        throw memoryLimit();
                                    }
                                    if (call == 2) {
                                        throw new SocketTimeoutException("slow replica");
                                    }
                                    return "ok";
                                });
        assertEquals("ok", result);
        assertEquals(3, calls.get());
    }

    @Test
    void productionExecutorNeverRetriesAStop() {
        AtomicInteger calls = new AtomicInteger();
        assertThrows(
                Stop.class,
                () ->
                        ReadRetries.executor(-1, STOP)
                                .get(
                                        () -> {
                                            calls.incrementAndGet();
                                            throw new Stop(memoryLimit());
                                        }));
        assertEquals(1, calls.get());
    }

    @Test
    void memoryLimitIsRetriedThreeTimesThenPropagates() {
        AtomicInteger calls = new AtomicInteger();
        FailsafeExecutor<String> reads = executor(10_000);
        ServerException e =
                assertThrows(
                        ServerException.class,
                        () ->
                                reads.get(
                                        () -> {
                                            calls.incrementAndGet();
                                            throw memoryLimit();
                                        }));
        assertEquals(241, e.getCode());
        assertEquals(1 + ReadRetries.MEMORY_LIMIT_RETRIES, calls.get());
    }

    @Test
    void memoryLimitStopsAfterItsOwnBudgetEvenWithRetryForever() {
        AtomicInteger calls = new AtomicInteger();
        FailsafeExecutor<String> reads = executor(-1);
        assertThrows(
                ServerException.class,
                () ->
                        reads.get(
                                () -> {
                                    calls.incrementAndGet();
                                    throw memoryLimit();
                                }));
        assertEquals(4, calls.get());
    }

    @Test
    void transientFailureStillRetriedUntilItPassesThroughTheExecutor() {
        AtomicInteger calls = new AtomicInteger();
        String result =
                executor(10_000)
                        .get(
                                () -> {
                                    if (calls.incrementAndGet() < 3) {
                                        throw new SocketTimeoutException("slow replica");
                                    }
                                    return "ok";
                                });
        assertEquals("ok", result);
    }

    @Test
    void stopIsNeverRetried() {
        AtomicInteger calls = new AtomicInteger();
        assertThrows(
                Stop.class,
                () ->
                        executor(-1)
                                .get(
                                        () -> {
                                            calls.incrementAndGet();
                                            throw new Stop(new SocketTimeoutException());
                                        }));
        assertEquals(1, calls.get());
    }

    @Test
    void retriesTransientFailuresUntilTheyPass() {
        AtomicInteger calls = new AtomicInteger();
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), STOP, 10_000);
        String result =
                Failsafe.with(policy)
                        .get(
                                () -> {
                                    if (calls.incrementAndGet() < 3) {
                                        throw new SocketTimeoutException("slow replica");
                                    }
                                    return "ok";
                                });
        assertEquals("ok", result);
        assertEquals(3, calls.get());
    }

    @Test
    void otherFailuresAreNotRetried() {
        AtomicInteger calls = new AtomicInteger();
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), STOP, 10_000);
        assertThrows(
                ServerException.class,
                () ->
                        Failsafe.with(policy)
                                .get(
                                        () -> {
                                            calls.incrementAndGet();
                                            throw new ServerException(62, "Syntax error", 400, "q");
                                        }));
        assertEquals(1, calls.get());
    }

    @Test
    void givesUpAfterTheTotalTime() {
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), STOP, 50);
        assertThrows(
                FailsafeException.class,
                () ->
                        Failsafe.with(policy)
                                .get(
                                        () -> {
                                            throw new SocketTimeoutException("down");
                                        }));
    }

    @Test
    void minusOneRetriesWithoutATimeLimit() {
        RetryPolicy<Object> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), STOP, -1);
        assertEquals(-1, policy.getConfig().getMaxRetries());
        assertEquals(null, policy.getConfig().getMaxDuration());
    }

    @Test
    void configSetsTheTotalTime() {
        RetryPolicy<Object> policy = ReadRetries.of(600_000, STOP);
        assertEquals(Duration.ofMillis(600_000), policy.getConfig().getMaxDuration());
    }
}
