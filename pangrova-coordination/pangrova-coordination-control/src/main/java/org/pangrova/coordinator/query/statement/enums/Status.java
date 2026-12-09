package org.pangrova.coordinator.query.statement.enums;

/** Stage-only compaction dispatch outcome relative to the original task owner. */
public enum Status {
    DISPATCH_ACKNOWLEDGED,
    ORIGINAL_REMAINS_OWNED,
    ORIGINAL_DRAIN_RETAINED
}
