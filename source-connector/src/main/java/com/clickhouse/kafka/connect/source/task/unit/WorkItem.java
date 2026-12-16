package com.clickhouse.kafka.connect.source.task.unit;

import java.util.Objects;

/** One piece of pending work: a unit of its kind, named by the key its progress is stored under. */
public final class WorkItem {

    private final UnitKind kind;
    private final String id;

    public WorkItem(UnitKind kind, String id) {
        this.kind = Objects.requireNonNull(kind, "kind");
        this.id = Objects.requireNonNull(id, "id");
    }

    public UnitKind kind() {
        return kind;
    }

    /** Stable across restarts, e.g. {@code 202610/0/3} for a tile; shown in logs. */
    public String id() {
        return id;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof WorkItem)) {
            return false;
        }
        WorkItem other = (WorkItem) o;
        return kind == other.kind && id.equals(other.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, id);
    }

    @Override
    public String toString() {
        return kind + " " + id;
    }
}
