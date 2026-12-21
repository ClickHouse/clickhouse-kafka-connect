package com.clickhouse.kafka.connect.source.clickhouse;

import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeExecutor;

/**
 * Runs a call under the read retry policies of {@link ReadRetries}, so callers don't depend on the
 * retry library. A thin wrapper: {@link #get} throws exactly what the library throws, after the
 * retries.
 */
public final class Retries<T> {

    /** A call that may be retried; it may throw anything. */
    @FunctionalInterface
    public interface Call<R> {
        R get() throws Throwable;
    }

    private final FailsafeExecutor<T> executor;

    Retries(FailsafeExecutor<T> executor) {
        this.executor = executor;
    }

    /** Runs calls once, with no retries (tests). */
    public static <T> Retries<T> none() {
        return new Retries<>(Failsafe.none());
    }

    /**
     * The call's result, retried as the policies allow. A runtime exception or an error is rethrown
     * as it is; any other exception is wrapped in the library's unchecked exception.
     */
    public <R extends T> R get(Call<R> call) {
        return executor.get(call::get);
    }
}
