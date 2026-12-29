package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/**
 * The frozen slice plan of a huge block whose slices are part committed, and the slices committed
 * under it, by slice number. The block's last slice is never among them: it adds the block to its
 * slot's delivered set instead.
 */
public final class CommittedSlices {

    private final Plan plan;
    private final String hash;
    private final IntervalSet done;

    private CommittedSlices(Plan plan, String hash, IntervalSet done) {
        this.plan = plan;
        this.hash = hash;
        this.done = done;
    }

    /**
     * @param done the numbers of the slices committed
     * @throws IllegalArgumentException if a slice number isn't one of the plan's units
     */
    public static CommittedSlices of(Plan plan, String hash, IntervalSet done) {
        if (done.max().isPresent() && done.max().getAsLong() >= plan.units().size()) {
            throw new IllegalArgumentException(
                    "slices " + done + " committed, but " + plan + " has fewer");
        }
        return new CommittedSlices(
                Objects.requireNonNull(plan), Objects.requireNonNull(hash), done);
    }

    public Plan plan() {
        return plan;
    }

    /** The hash the slice plan is stored under. */
    public String hash() {
        return hash;
    }

    public IntervalSet done() {
        return done;
    }

    @Override
    public String toString() {
        return "slices " + done + " of " + plan + " #" + hash;
    }
}
