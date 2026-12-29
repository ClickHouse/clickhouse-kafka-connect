package com.clickhouse.kafka.connect.source.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** The source table as {@code system.tables} describes it. */
public final class TableInfo {

    private static final String PLAIN_MERGE_TREE = "MergeTree";

    private final String engine;
    private final String engineFull;
    private final String sortingKey;
    private final String uuid;

    public TableInfo(String engine, String engineFull, String sortingKey, String uuid) {
        this.engine = Objects.requireNonNull(engine);
        this.engineFull = Objects.requireNonNull(engineFull);
        this.sortingKey = Objects.requireNonNull(sortingKey);
        this.uuid = Objects.requireNonNull(uuid);
    }

    public String engine() {
        return engine;
    }

    /** The full engine clause, including its {@code SETTINGS}. */
    public String engineFull() {
        return engineFull;
    }

    /** The sort key as ClickHouse prints it, e.g. {@code "tenant, ts"}; empty for no key. */
    public String sortingKey() {
        return sortingKey;
    }

    /**
     * The sort key's expressions in order, as the server prints them: {@code "tenant, toDate(ts)"}
     * gives {@code [tenant, toDate(ts)]}. Commas inside brackets or quotes don't split.
     */
    public List<String> sortingKeyExpressions() {
        List<String> expressions = new ArrayList<>();
        int depth = 0;
        char quote = 0;
        int start = 0;
        for (int i = 0; i < sortingKey.length(); i++) {
            char c = sortingKey.charAt(i);
            if (quote != 0) {
                if (c == '\\') {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '`' || c == '"') {
                quote = c;
            } else if (c == '(' || c == '[' || c == '{') {
                depth++;
            } else if (c == ')' || c == ']' || c == '}') {
                depth--;
            } else if (c == ',' && depth == 0) {
                expressions.add(sortingKey.substring(start, i).trim());
                start = i + 1;
            }
        }
        String last = sortingKey.substring(start).trim();
        if (!last.isEmpty()) {
            expressions.add(last);
        }
        return List.copyOf(expressions);
    }

    public String uuid() {
        return uuid;
    }

    /**
     * Whether a block number can be given out again: plain MergeTree numbers blocks in memory from
     * the parts on disk when the table loads, so a part lost before it reached disk leaves its
     * number free (hld-v4 §10). Replicated engines take numbers from Keeper and never reuse them.
     */
    public boolean reusesBlockNumbers() {
        return PLAIN_MERGE_TREE.equals(engine);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof TableInfo)) {
            return false;
        }
        TableInfo other = (TableInfo) o;
        return engine.equals(other.engine)
                && engineFull.equals(other.engineFull)
                && sortingKey.equals(other.sortingKey)
                && uuid.equals(other.uuid);
    }

    @Override
    public int hashCode() {
        return Objects.hash(engine, engineFull, sortingKey, uuid);
    }

    @Override
    public String toString() {
        return engine + " ORDER BY (" + sortingKey + ")";
    }
}
