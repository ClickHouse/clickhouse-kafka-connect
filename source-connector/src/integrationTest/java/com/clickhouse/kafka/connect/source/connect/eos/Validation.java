package com.clickhouse.kafka.connect.source.connect.eos;

/**
 * Settings shared by the long validation runs (gate G-F). They run only under the {@code
 * validationTest} Gradle task, which selects the {@value #TAG} tag; {@code integrationTest} leaves
 * them out.
 */
public final class Validation {

    public static final String TAG = "validation";
    static final String ROWS_PROPERTY = "validation.rows";
    static final String WORKER_HEAP_PROPERTY = "validation.worker.heap";

    private static final long DEFAULT_ROWS = 10_000_000;
    private static final String DEFAULT_WORKER_HEAP = "4g";

    private Validation() {}

    /** The rows a run copies: {@value #ROWS_PROPERTY}, 10M unless set. */
    static long rows() {
        return Long.getLong(ROWS_PROPERTY, DEFAULT_ROWS);
    }

    /** The build under test, with a worker heap for W = 100,000 units read four at a time. */
    public static StackOptions stackOptions() {
        return StackOptions.defaults()
                .withWorkerHeap(System.getProperty(WORKER_HEAP_PROPERTY, DEFAULT_WORKER_HEAP));
    }
}
