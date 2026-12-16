package com.clickhouse.kafka.connect.source.task.unit;

/** How a read proves it covered every block it had to (hld-v4 §6 D4). */
public enum Coverage {
    /** The answering server's parts, from their marker rows, hold every required block. */
    MARKERS,
    /** The part read by name holds the block: its marker or its rows. */
    OWN_PART
}
