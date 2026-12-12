package org.pangrova.streaming.cdc.enums;

/** Recovery action for one persisted CDC stream. */
public enum RecoveryAction {
    REASSIGN_ORPHAN,
    RECOVER_FAILED,
    RECOVER_IN_FLIGHT,
    SKIP
}
