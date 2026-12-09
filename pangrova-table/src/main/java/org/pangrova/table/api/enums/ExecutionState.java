package org.pangrova.table.api.enums;

/** No current ownership is inferred solely from a logical maintenance state. */
public enum ExecutionState {
    ORIGINAL_ACTIVE,
    RECOVERY_ACTIVE,
    EXPIRED,
    RETIRED,
    UNRESOLVED,
    UNAVAILABLE
}
