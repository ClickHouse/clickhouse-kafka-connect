package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** One granule of a part's primary index: its rows and its first key. */
public final class Mark {

    private final String part;
    private final long rows;
    private final Optional<List<String>> cut;

    /**
     * @param cut the granule's first key as ClickHouse literals, one per key column read; empty
     *     when a value can't start a tile (NULL, NaN, infinity)
     */
    public Mark(String part, long rows, Optional<List<String>> cut) {
        this.part = Objects.requireNonNull(part);
        this.rows = rows;
        this.cut = cut.map(List::copyOf);
    }

    public String part() {
        return part;
    }

    public long rows() {
        return rows;
    }

    public Optional<List<String>> cut() {
        return cut;
    }

    @Override
    public String toString() {
        return part + ":" + rows + cut.map(c -> "@" + c).orElse("");
    }
}
