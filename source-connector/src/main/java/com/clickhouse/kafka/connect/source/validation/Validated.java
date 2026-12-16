package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ReadGuard;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import java.util.List;

/** The ports with their checks around them, so a caller can't read past a check. */
public final class Validated {

    private Validated() {}

    /** Checks each unit's plan values against the table's {@code sortKey} before reading it. */
    public static UnitSource unitSource(
            UnitSource reads, Validators validators, List<String> sortKey) {
        return new ValidatedUnitSource(reads, validators, sortKey);
    }

    /** The checks a reader runs as a result streams in. */
    public static ReadGuard reads(Validators validators) {
        return new ValidatedReads(validators);
    }
}
