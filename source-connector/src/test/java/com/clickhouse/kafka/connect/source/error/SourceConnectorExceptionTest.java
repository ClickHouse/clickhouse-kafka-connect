package com.clickhouse.kafka.connect.source.error;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.Test;

class SourceConnectorExceptionTest {

    @Test
    void messageStartsWithTheReasonCode() {
        assertEquals(
                "[IDENTITY] slot 5 claimed block 7",
                new IdentityConflictException("slot 5 claimed block 7").getMessage());
    }

    @Test
    void eachExceptionHasItsReasonCode() {
        List<SourceConnectorException> all =
                List.of(
                        new IneligibleTableException("x"),
                        new AttachedPartException("x"),
                        new IncompleteReadException("x"),
                        new ReusedBlockNumberException("x"),
                        new IdentityConflictException("x"),
                        new PartialCommitException("x"));
        assertEquals(
                List.of("SETTINGS", "ATTACH", "RANGE_CHECK", "REUSE", "IDENTITY", "PARTIAL_OFFSET"),
                all.stream()
                        .map(SourceConnectorException::reasonCode)
                        .collect(Collectors.toList()));
        all.forEach(e -> assertFalse(RetriableException.class.isInstance(e), e.toString()));
    }

    @Test
    void causeIsKept() {
        IllegalArgumentException cause = new IllegalArgumentException("bad json");
        assertSame(cause, new IdentityConflictException("plan unreadable", cause).getCause());
    }
}
