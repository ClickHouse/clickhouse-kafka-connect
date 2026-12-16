package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.model.ReadGuard;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.List;

/** A unit query with the checks the validated reader runs around it, in the same order. */
final class CheckedQuery {

    private static final Validators VALIDATORS = Validators.builtIn();

    private final UnitQuery query;
    private final UnitSource planCheck;
    private final ReadGuard guard = Validated.reads(VALIDATORS);

    private CheckedQuery(UnitQuery query, List<String> sortKey) {
        this.query = query;
        this.planCheck = Validated.unitSource(unit -> null, VALIDATORS, sortKey);
    }

    static CheckedQuery of(String database, String table, ReadShape shape, List<String> sortKey) {
        return new CheckedQuery(UnitQuery.of(database, table, shape, sortKey), sortKey);
    }

    UnitQuery.Statement statement(ReadUnit unit) {
        planCheck.read(unit);
        return query.statement(unit);
    }

    void requireTypesAsAtTaskStart(List<ClickHouseColumn> resultColumns) {
        guard.header(query.header(resultColumns));
    }

    List<String> columnNames() {
        return query.columnNames();
    }
}
