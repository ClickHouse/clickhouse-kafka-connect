package com.clickhouse.kafka.connect.source.model.port;

/**
 * Runs a call that may fail for a temporary reason, retrying it as its policy allows, so callers
 * depend on neither the policy nor the retry library.
 */
@FunctionalInterface
public interface Retrier {

    /** A call that may be retried; it may throw a checked exception. */
    @FunctionalInterface
    interface Call<T> {
        T call() throws Exception;
    }

    /**
     * The call's result, retried as the policy allows. A runtime exception or an error is rethrown
     * as it is, after the retries.
     */
    <T> T get(Call<T> call);
}
