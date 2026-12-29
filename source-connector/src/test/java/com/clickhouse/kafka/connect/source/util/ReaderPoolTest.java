package com.clickhouse.kafka.connect.source.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ReaderPoolTest {

    private static final Duration LIMIT = Duration.ofSeconds(10);

    private final ReaderPool<String, String> pool = ReaderPool.open(3, "test-reader");
    private final List<String> finished = Collections.synchronizedList(new ArrayList<>());

    @AfterEach
    void close() {
        pool.close();
    }

    private ReaderPool.Read<String> finishing(String name) {
        return () -> {
            finished.add(name);
            return name;
        };
    }

    // blocks until interrupted, then counts down
    private static ReaderPool.Read<String> blockedUntilInterrupted(CountDownLatch interrupted) {
        return () -> {
            try {
                new CountDownLatch(1).await();
                return "never";
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        };
    }

    private String take() throws InterruptedException {
        return pool.take().orElseThrow().result();
    }

    @Test
    void resultsComeBackInPickOrderWhateverOrderTheReadsFinishIn() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    CountDownLatch othersDone = new CountDownLatch(2);
                    pool.submit(
                            "a",
                            () -> {
                                othersDone.await();
                                finished.add("a");
                                return "a";
                            });
                    pool.submit("b", counting("b", othersDone));
                    pool.submit("c", counting("c", othersDone));
                    assertEquals(List.of("a", "b", "c"), List.of(take(), take(), take()));
                    assertEquals("a", finished.get(2), "a finished last: " + finished);
                    assertTrue(pool.isEmpty());
                });
    }

    private ReaderPool.Read<String> counting(String name, CountDownLatch done) {
        return () -> {
            String result = finishing(name).read();
            done.countDown();
            return result;
        };
    }

    @Test
    void thePicksAreReadAtTheSameTime() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    CyclicBarrier allThree = new CyclicBarrier(3);
                    for (String name : List.of("a", "b", "c")) {
                        pool.submit(
                                name,
                                () -> {
                                    try {
                                        allThree.await(5, TimeUnit.SECONDS);
                                    } catch (Exception e) {
                                        throw new IllegalStateException("not in parallel", e);
                                    }
                                    return name;
                                });
                    }
                    assertTrue(pool.isFull());
                    assertEquals(List.of("a", "b", "c"), List.of(take(), take(), take()));
                });
    }

    @Test
    void aFullPoolTakesNoMorePicks() {
        CountDownLatch interrupted = new CountDownLatch(3);
        for (String name : List.of("a", "b", "c")) {
            pool.submit(name, blockedUntilInterrupted(interrupted));
        }
        assertThrows(IllegalStateException.class, () -> pool.submit("d", finishing("d")));
        assertEquals(List.of("a", "b", "c"), pool.picks());
    }

    @Test
    void aReadThatFailsIsRaisedBeforeTheOlderReadsFinish() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    CountDownLatch interrupted = new CountDownLatch(1);
                    IllegalStateException failure = new IllegalStateException("b failed");
                    pool.submit("a", blockedUntilInterrupted(interrupted));
                    pool.submit(
                            "b",
                            () -> {
                                throw failure;
                            });
                    IllegalStateException raised =
                            assertThrows(IllegalStateException.class, pool::take);
                    assertSame(failure, raised);
                    assertEquals(List.of("a", "b"), pool.discard());
                    assertTrue(interrupted.await(5, TimeUnit.SECONDS), "a was cancelled");
                    assertTrue(pool.isEmpty());
                });
    }

    @Test
    void afterADiscardTheOldFailureIsForgotten() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    pool.submit(
                            "a",
                            () -> {
                                throw new IllegalStateException("a failed");
                            });
                    assertThrows(IllegalStateException.class, pool::take);
                    pool.discard();
                    pool.submit("b", finishing("b"));
                    assertEquals("b", take());
                });
    }

    @Test
    void anErrorOfAReadIsRaisedAsItIs() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    pool.submit(
                            "a",
                            () -> {
                                throw new AssertionError("a broke");
                            });
                    assertThrows(AssertionError.class, pool::take);
                });
    }

    @Test
    void closeWakesATakeWaitingForARead() {
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    CountDownLatch interrupted = new CountDownLatch(1);
                    pool.submit("a", blockedUntilInterrupted(interrupted));
                    AtomicReference<Optional<ReaderPool.Done<String, String>>> taken =
                            new AtomicReference<>();
                    Thread poller =
                            new Thread(
                                    () -> {
                                        try {
                                            taken.set(pool.take());
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    });
                    poller.start();
                    Thread.sleep(100);
                    pool.close();
                    poller.join();
                    assertEquals(Optional.empty(), taken.get(), "nothing comes back after close");
                    assertTrue(interrupted.await(5, TimeUnit.SECONDS), "the read was cancelled");
                    assertTrue(pool.isClosed());
                });
    }

    @Test
    void aClosedPoolTakesNoPicks() {
        pool.close();
        assertFalse(pool.submit("a", finishing("a")));
        assertTrue(pool.isEmpty());
    }

    @Test
    void takeNeedsAPick() {
        assertThrows(IllegalStateException.class, pool::take);
    }
}
