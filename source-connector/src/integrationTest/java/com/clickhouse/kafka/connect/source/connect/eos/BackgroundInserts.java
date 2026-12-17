package com.clickhouse.kafka.connect.source.connect.eos;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Inserts into a run's table from a background thread until {@code totalRows} rows are in or it is
 * stopped: one INSERT of {@code rowsPerInsert} rows every {@code pause}. An insert that fails
 * (ClickHouse restarting) is retried after the pause and remembered; the table, not this count, is
 * what the copy is checked against, so an insert that failed after it landed changes nothing.
 */
final class BackgroundInserts implements AutoCloseable {

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong inserted = new AtomicLong();
    private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
    private final Thread thread;

    BackgroundInserts(
            ValidationRun run, long firstId, long totalRows, long rowsPerInsert, Duration pause) {
        thread =
                new Thread(
                        () -> {
                            while (running.get() && inserted.get() < totalRows) {
                                long rows = Math.min(rowsPerInsert, totalRows - inserted.get());
                                try {
                                    run.insert(firstId + inserted.get(), rows, rowsPerInsert);
                                    inserted.addAndGet(rows);
                                } catch (RuntimeException e) {
                                    if (!running.get()) {
                                        return;
                                    }
                                    failure.compareAndSet(null, e);
                                }
                                ConnectStack.sleep(pause);
                            }
                        },
                        "inserts-" + run.name());
        thread.start();
    }

    /** Rows inserted so far. */
    long inserted() {
        return inserted.get();
    }

    /** Waits until every row is in. */
    void awaitDone(Duration timeout) {
        join(timeout);
        if (thread.isAlive()) {
            throw new AssertionError("inserts not done in " + timeout);
        }
    }

    private void join(Duration timeout) {
        try {
            thread.join(timeout.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    /** The first insert that failed, if any did; retried inserts during a restart count. */
    RuntimeException firstFailure() {
        return failure.get();
    }

    @Override
    public void close() {
        running.set(false);
        join(Duration.ofMinutes(2));
    }
}
