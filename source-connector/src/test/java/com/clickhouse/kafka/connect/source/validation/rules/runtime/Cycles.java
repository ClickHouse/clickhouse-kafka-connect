package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;

/** Cycles of {@code shop.orders} that pass every running check; tests change one input. */
final class Cycles {

    private Cycles() {}

    static PollCycle.Builder of() {
        return of(new FakeMetadata());
    }

    static PollCycle.Builder of(FakeMetadata metadata) {
        return PollCycle.builder("shop", "orders")
                .table(metadata.eligibility(), FakeMetadata.UUID)
                .server("26.8.1.1", "26.8");
    }
}
