package com.clickhouse.kafka.connect.source.model.port;

import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;

/**
 * What a reader calls before it queries and while a result streams in, so a bad plan value never
 * reaches the SQL and a bad result stops the read where it is found. The validators implement it;
 * the adapter knows only this port.
 */
public interface ReadGuard {

    /** Before anything is sent to the server: the values the unit brings into the query. */
    void unit(ReadUnit unit);

    /** Before the first row, with the columns the server returned. */
    void header(ResultHeader header);

    /** Once per part name the server returns, for a row or a marker, before it's parsed. */
    void part(String name);

    /** Every row, in order. */
    void row(RowCheck row);
}
