package com.clickhouse.kafka.connect.source.connect.guard;

/**
 * The guards' timings, for the tests of the task loop in {@code connect}: a test there moves its
 * clock past the guards' interval, and reads how far back the first cycle looks.
 */
public final class GuardTimings {

    /** {@link RuntimeGuards#MIN_INTERVAL_MS}. */
    public static final long MIN_INTERVAL_MS = RuntimeGuards.MIN_INTERVAL_MS;

    /** {@link RuntimeGuards#FIRST_LOOKBACK_S}. */
    public static final long FIRST_LOOKBACK_S = RuntimeGuards.FIRST_LOOKBACK_S;

    private GuardTimings() {}
}
