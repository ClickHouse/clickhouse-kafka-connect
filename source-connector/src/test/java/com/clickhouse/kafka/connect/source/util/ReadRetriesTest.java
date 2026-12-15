package com.clickhouse.kafka.connect.source.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.client.api.ServerException;
import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeException;
import dev.failsafe.RetryPolicy;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReadRetriesTest {

    private static final Duration SHORT = Duration.ofMillis(1);

    @Test
    void retriesTransientFailuresUntilTheyPass() {
        AtomicInteger calls = new AtomicInteger();
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), 10_000);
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
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), 10_000);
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
        RetryPolicy<String> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), 50);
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
        RetryPolicy<Object> policy = ReadRetries.policy(SHORT, SHORT.multipliedBy(2), -1);
        assertEquals(-1, policy.getConfig().getMaxRetries());
        assertEquals(null, policy.getConfig().getMaxDuration());
    }

    @Test
    void configSetsTheTotalTime() {
        RetryPolicy<Object> policy = ReadRetries.of(600_000);
        assertEquals(Duration.ofMillis(600_000), policy.getConfig().getMaxDuration());
    }
}
