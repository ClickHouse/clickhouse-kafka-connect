package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.PartName;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.model.port.ReadGuard;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** What the reader does with a result, given as markers and rows: checks each, then covers. */
public final class CheckedReads {

    private CheckedReads() {}

    /** Markers first, then rows, as the guard would see them streamed. */
    public static ReadResult check(ReadUnit unit, List<ReadRow> rows, Set<String> markers) {
        ReadGuard guard = Validated.reads(Validators.builtIn(), unit.keyColumns());
        Map<String, PartName> parts = new LinkedHashMap<>();
        for (String marker : markers) {
            parts.computeIfAbsent(marker, name -> parsed(guard, name));
        }
        RowCheck check = new RowCheck(unit);
        for (ReadRow row : rows) {
            PartName part = parts.computeIfAbsent(row.part(), name -> parsed(guard, name));
            guard.row(check.at(row, part));
        }
        return ReadResult.of(unit, rows, parts.values());
    }

    private static PartName parsed(ReadGuard guard, String name) {
        guard.part(name);
        return PartName.parse(name);
    }
}
