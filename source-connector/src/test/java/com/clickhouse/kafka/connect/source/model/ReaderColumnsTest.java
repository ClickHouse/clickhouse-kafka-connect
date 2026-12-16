package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Set;
import org.junit.jupiter.api.Test;

class ReaderColumnsTest {

    @Test
    void reservedNamesCoverTheReaderAndVirtualColumns() {
        assertEquals(
                Set.of(
                        "__p",
                        "__b",
                        "__o",
                        "__part",
                        "__s",
                        "__parts",
                        "_part",
                        "_partition_id",
                        "_block_number",
                        "_block_offset"),
                ReaderColumns.RESERVED);
    }
}
