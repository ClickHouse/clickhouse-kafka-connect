package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class PlanWatchTest {

    private final AtomicInteger checks = new AtomicInteger();
    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicInteger generation = new AtomicInteger();
    private final List<Exception> raised = new CopyOnWriteArrayList<>();
    private PlanWatch watch;

    @AfterEach
    void stop() {
        if (watch != null) {
            watch.close();
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out");
            Thread.sleep(5);
        }
    }

    private void watch(Supplier<Optional<String>> reason) {
        watch =
                PlanWatch.every(
                        5,
                        () -> {
                            checks.incrementAndGet();
                            return new PlanStatus(generation.get(), reason.get());
                        },
                        requests::incrementAndGet,
                        raised::add);
    }

    @Test
    void staleTasksGetOneRequestUntilTheConnectorPlansAgain() throws InterruptedException {
        watch(() -> Optional.of("stale"));
        await(() -> requests.get() == 1);
        await(() -> checks.get() > 5);
        assertEquals(1, requests.get(), "one request per generation");
        generation.incrementAndGet();
        await(() -> requests.get() == 2);
    }

    @Test
    void anUnansweredRequestIsMadeAgainAfterAWhile() throws InterruptedException {
        watch(() -> Optional.of("stale"));
        await(() -> checks.get() > PlanWatch.REQUEST_AGAIN_AFTER_CHECKS + 1);
        await(() -> requests.get() == 2);
    }

    @Test
    void nothingIsRequestedWhileThePlansHold() throws InterruptedException {
        watch(Optional::empty);
        await(() -> checks.get() > 5);
        assertEquals(0, requests.get());
    }

    @Test
    void aFailedCheckRunsAgain() throws InterruptedException {
        AtomicInteger calls = new AtomicInteger();
        watch(
                () -> {
                    if (calls.incrementAndGet() == 1) {
                        throw new IllegalStateException("offsets unavailable");
                    }
                    return Optional.of("stale");
                });
        await(() -> requests.get() == 1);
    }

    // two committed plans for one sweep: the tasks stop too, and nothing can resolve it
    @Test
    void aStopFoundByTheCheckFailsTheConnectorAndEndsTheCheck() throws InterruptedException {
        watch(
                () -> {
                    throw new IdentityConflictException("two committed plans");
                });
        await(() -> raised.size() == 1);
        int after = checks.get();
        Thread.sleep(50);
        assertEquals(after, checks.get());
        assertEquals(0, requests.get());
    }

    @Test
    void closeEndsTheCheck() throws InterruptedException {
        watch(Optional::empty);
        await(() -> checks.get() > 0);
        watch.close();
        int after = checks.get();
        Thread.sleep(50);
        assertEquals(after, checks.get());
    }
}
