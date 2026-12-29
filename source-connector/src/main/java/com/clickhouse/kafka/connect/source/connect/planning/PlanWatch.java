package com.clickhouse.kafka.connect.source.connect.planning;

import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs the connector's check of the plans while its tasks run, on one daemon thread, and asks
 * Connect for new task configs when they are stale. One request is made per generation of task
 * configs, and made again if Connect hasn't planned again after a while.
 */
public final class PlanWatch implements AutoCloseable {

    static final String THREAD_NAME = "clickhouse-source-plan-check";
    static final int REQUEST_AGAIN_AFTER_CHECKS = 12;

    private static final Logger LOG = LoggerFactory.getLogger(PlanWatch.class);
    private static final long STOP_WAIT_MS = 5_000;

    private final Supplier<PlanStatus> status;
    private final Runnable requestReconfiguration;
    private final Consumer<Exception> raiseError;
    private final ScheduledExecutorService scheduler;
    private int requestedIn = -1;
    private int checksSinceRequest;

    private PlanWatch(
            Supplier<PlanStatus> status,
            Runnable requestReconfiguration,
            Consumer<Exception> raiseError) {
        this.status = status;
        this.requestReconfiguration = requestReconfiguration;
        this.raiseError = raiseError;
        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        task -> {
                            Thread thread = new Thread(task, THREAD_NAME);
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /**
     * Starts the check.
     *
     * @param status why the tasks need new configs, if they do, with the generation of task configs
     *     it checked
     * @param raiseError fails the connector with a stop the check found, which no new plan can
     *     resolve; the check ends then
     */
    public static PlanWatch every(
            long intervalMs,
            Supplier<PlanStatus> status,
            Runnable requestReconfiguration,
            Consumer<Exception> raiseError) {
        PlanWatch watch = new PlanWatch(status, requestReconfiguration, raiseError);
        watch.scheduler.scheduleWithFixedDelay(
                watch::check, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        return watch;
    }

    // only the scheduler's thread runs it
    private void check() {
        try {
            PlanStatus checked = status.get();
            Optional<String> stale = checked.reason();
            int current = checked.generation();
            if (stale.isEmpty()) {
                return;
            }
            boolean answered = current != requestedIn;
            if (answered || ++checksSinceRequest > REQUEST_AGAIN_AFTER_CHECKS) {
                LOG.info(
                        "the tasks' plans are stale, so the connector plans again: {}",
                        stale.get());
                requestedIn = current;
                checksSinceRequest = 0;
                requestReconfiguration.run();
            }
        } catch (SourceConnectorException e) {
            LOG.error("the check of the committed plans found a stop", e);
            scheduler.shutdown();
            raiseError.accept(e);
        } catch (RuntimeException e) {
            if (scheduler.isShutdown()) {
                // the connector stops and interrupted the read; Connect's reader logs that itself
                return;
            }
            // the tasks check their plans themselves; the next check tries again
            LOG.warn("the check of the committed plans failed; it runs again", e);
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(STOP_WAIT_MS, TimeUnit.MILLISECONDS)) {
                LOG.warn("the plan check didn't stop within {} ms", STOP_WAIT_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
