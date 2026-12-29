package com.clickhouse.kafka.connect.source.util;

/** Waits between two tries of something; tests pass one that doesn't wait. */
@FunctionalInterface
public interface Sleeper {

    /**
     * @throws InterruptedException if the thread is interrupted while it waits
     */
    void sleep(long ms) throws InterruptedException;
}
