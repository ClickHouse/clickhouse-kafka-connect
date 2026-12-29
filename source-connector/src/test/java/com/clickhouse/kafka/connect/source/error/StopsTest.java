package com.clickhouse.kafka.connect.source.error;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class StopsTest {

    @Test
    void eachReasonHasItsException() {
        assertInstanceOf(IneligibleTableException.class, Stops.of(ReasonCode.SETTINGS, "m"));
        assertInstanceOf(IdentityConflictException.class, Stops.of(ReasonCode.IDENTITY, "m"));
        assertInstanceOf(IncompleteReadException.class, Stops.of(ReasonCode.RANGE_CHECK, "m"));
        assertInstanceOf(AttachedPartException.class, Stops.of(ReasonCode.ATTACH, "m"));
        assertInstanceOf(ReusedBlockNumberException.class, Stops.of(ReasonCode.REUSE, "m"));
        assertInstanceOf(PartialCommitException.class, Stops.of(ReasonCode.PARTIAL_OFFSET, "m"));
        assertInstanceOf(DroppedRecordException.class, Stops.of(ReasonCode.DROPPED, "m"));
        assertInstanceOf(DroppedPartitionException.class, Stops.of(ReasonCode.PARTITION_DROP, "m"));
    }

    @Test
    void theMessageCarriesTheReasonCode() {
        SourceConnectorException e = Stops.of(ReasonCode.RANGE_CHECK, "blocks 3-4 missing");
        assertEquals("[RANGE_CHECK] blocks 3-4 missing", e.getMessage());
        assertEquals("RANGE_CHECK", e.reasonCode());
    }

    @Test
    void aWarningIsNotAStop() {
        assertThrows(IllegalArgumentException.class, () -> Stops.of(ReasonCode.WARNING, "m"));
    }

    @Test
    void everyStopReasonIsMapped() {
        for (ReasonCode reason : ReasonCode.values()) {
            if (reason.isStop()) {
                assertEquals(reason.name(), Stops.of(reason, "m").reasonCode());
            }
        }
    }
}
