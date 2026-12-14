package com.clickhouse.kafka.connect.source.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

class StopExceptionTest {

    @Test
    void messageStartsWithTheReason() {
        StopException e = new StopException(StopReason.IDENTITY, "slot 5 claimed block 7");
        assertEquals("STOP IDENTITY: slot 5 claimed block 7", e.getMessage());
        assertEquals(StopReason.IDENTITY, e.reason());
    }

    @Test
    void isAConnectExceptionSoTheTaskFails() {
        assertTrue(new StopException(StopReason.SETTINGS, "x") instanceof ConnectException);
    }
}
