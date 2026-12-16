package com.clickhouse.kafka.connect.source.clickhouse;

/**
 * Rewrites how a column is read so that the server enforces exactness: not a check with a verdict,
 * but a query the server fails rather than answer inexactly.
 */
interface QueryShaper {

    /** Stable, as {@code read.condition}; listed on the rules page. */
    String id();

    /** One line for the rules page. */
    String describe();

    boolean appliesTo(ParsedColumn column);

    /** Whether marker rows need it too: true when it changes the column's result type. */
    boolean changesType();

    String shape(ParsedColumn column, String expression);
}
