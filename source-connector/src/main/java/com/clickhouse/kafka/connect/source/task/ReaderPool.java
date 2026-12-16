package com.clickhouse.kafka.connect.source.task;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reads up to a fixed number of picks at once, each on a thread of its own, and hands back what
 * they read one at a time, in the order they were submitted. The first read that fails is raised by
 * the next {@link #take}, even while older reads are still running; {@link #discard} then cancels
 * the rest. One thread submits and takes; only {@link #close} may be called from another.
 *
 * @param <P> what the caller picked to read, handed back with what its read returned
 * @param <R> what a read returns
 */
public final class ReaderPool<P, R> implements AutoCloseable {

    /** One read, run on a reader thread. */
    @FunctionalInterface
    public interface Read<R> {
        /**
         * @throws InterruptedException if the read is cancelled while it waits
         */
        R read() throws InterruptedException;
    }

    /** A pick and what its read returned. */
    public static final class Done<P, R> {
        private final P pick;
        private final R result;

        Done(P pick, R result) {
            this.pick = pick;
            this.result = result;
        }

        public P pick() {
            return pick;
        }

        public R result() {
            return result;
        }
    }

    private static final class InFlight<P, R> {
        final P pick;
        final CompletableFuture<R> result;
        final Future<?> running;

        InFlight(P pick, CompletableFuture<R> result, Future<?> running) {
            this.pick = pick;
            this.result = result;
            this.running = running;
        }
    }

    private final int capacity;
    private final ExecutorService readers;
    private final Deque<InFlight<P, R>> inFlight = new ArrayDeque<>();
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    // completed by the first read that fails since the last discard
    private CompletableFuture<Void> firstFailure = new CompletableFuture<>();

    private ReaderPool(int capacity, ExecutorService readers) {
        this.capacity = capacity;
        this.readers = readers;
    }

    /**
     * A pool of {@code threads} readers. Its threads are started on the first picks, as daemon
     * threads named {@code <name>-<n>}.
     *
     * @throws IllegalArgumentException if {@code threads} is below 1
     */
    public static <P, R> ReaderPool<P, R> open(int threads, String name) {
        if (threads < 1) {
            throw new IllegalArgumentException("a reader pool needs a thread, not " + threads);
        }
        return new ReaderPool<>(threads, Executors.newFixedThreadPool(threads, named(name)));
    }

    private static ThreadFactory named(String name) {
        AtomicInteger count = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, name + "-" + count.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    public int capacity() {
        return capacity;
    }

    /** Picks submitted and not yet taken or discarded, read or not. */
    public int size() {
        return inFlight.size();
    }

    public boolean isEmpty() {
        return inFlight.isEmpty();
    }

    public boolean isFull() {
        return inFlight.size() >= capacity;
    }

    public boolean isClosed() {
        return closed.isDone();
    }

    /** The picks not yet taken, oldest first. */
    public List<P> picks() {
        List<P> picks = new ArrayList<>(inFlight.size());
        inFlight.forEach(f -> picks.add(f.pick));
        return picks;
    }

    /**
     * Starts reading {@code pick} on a free reader, or as soon as one is free.
     *
     * @return false if the pool is closed: nothing was submitted
     * @throws IllegalStateException if the pool already holds {@link #capacity} picks
     */
    public boolean submit(P pick, Read<R> read) {
        Objects.requireNonNull(read, "read");
        if (isFull()) {
            throw new IllegalStateException(
                    "the pool holds " + capacity + " picks already; take one first: " + picks());
        }
        if (isClosed()) {
            return false;
        }
        CompletableFuture<R> result = new CompletableFuture<>();
        CompletableFuture<Void> failure = firstFailure;
        Future<?> running;
        try {
            running =
                    readers.submit(
                            () -> {
                                try {
                                    result.complete(read.read());
                                } catch (Throwable t) {
                                    result.completeExceptionally(t);
                                    failure.completeExceptionally(t);
                                }
                            });
        } catch (RejectedExecutionException e) {
            return false; // closed since the check
        }
        inFlight.addLast(new InFlight<>(Objects.requireNonNull(pick, "pick"), result, running));
        return true;
    }

    /**
     * Waits until the oldest pick is read, and hands it back.
     *
     * @return empty once the pool is closed
     * @throws RuntimeException or {@link Error} the first failure of any read since the last {@link
     *     #discard}, as the read threw it, even if older reads are still running; the picks stay
     *     until {@link #discard}
     * @throws InterruptedException if a read threw it, or this thread is interrupted while it waits
     * @throws IllegalStateException if there is no pick to take
     */
    public Optional<Done<P, R>> take() throws InterruptedException {
        InFlight<P, R> oldest = inFlight.peekFirst();
        if (oldest == null) {
            throw new IllegalStateException("no pick to take");
        }
        try {
            // a failure first: of several already complete, anyOf takes the first in order
            CompletableFuture.anyOf(firstFailure, closed, oldest.result).get();
        } catch (ExecutionException e) {
            if (isClosed()) {
                return Optional.empty();
            }
            throw rethrown(e.getCause());
        }
        if (isClosed()) {
            return Optional.empty();
        }
        inFlight.removeFirst();
        return Optional.of(new Done<>(oldest.pick, oldest.result.join()));
    }

    /**
     * Cancels every pick not yet taken, interrupting its read, and forgets any failure. Whatever a
     * cancelled read still returns is dropped.
     *
     * @return the picks cancelled, oldest first
     */
    public List<P> discard() {
        List<P> picks = picks();
        inFlight.forEach(f -> f.running.cancel(true));
        inFlight.clear();
        firstFailure = new CompletableFuture<>();
        return picks;
    }

    /**
     * Cancels every read and stops the readers; a {@link #take} waiting returns empty. Safe to call
     * from any thread, and more than once.
     */
    @Override
    public void close() {
        closed.complete(null);
        readers.shutdownNow();
    }

    // anyOf relays a failure wrapped in a CompletionException
    private static RuntimeException rethrown(Throwable failure) throws InterruptedException {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof RuntimeException) {
            throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        if (cause instanceof InterruptedException) {
            throw (InterruptedException) cause;
        }
        // Read declares only InterruptedException; anything else was thrown sneakily
        throw new IllegalStateException("a read failed", cause);
    }
}
