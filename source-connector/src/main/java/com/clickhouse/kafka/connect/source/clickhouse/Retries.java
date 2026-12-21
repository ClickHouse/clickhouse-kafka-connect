package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.model.port.Retrier;
import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeExecutor;

/**
 * Runs a call under the read retry policies of {@link ReadRetries}, so callers don't depend on the
 * retry library. A thin wrapper: {@link #get} throws exactly what the library throws, after the
 * retries.
 */
public final class Retries implements Retrier {

    private final FailsafeExecutor<Object> executor;

    Retries(FailsafeExecutor<Object> executor) {
        this.executor = executor;
    }

    /** Runs calls once, with no retries (tests). */
    public static Retries none() {
        return new Retries(Failsafe.none());
    }

    /**
     * The call's result, retried as the policies allow. A runtime exception or an error is rethrown
     * as it is; any other exception is wrapped in the library's unchecked exception.
     */
    @Override
    public <T> T get(Call<T> call) {
        return executor.get(call::call);
    }
}
