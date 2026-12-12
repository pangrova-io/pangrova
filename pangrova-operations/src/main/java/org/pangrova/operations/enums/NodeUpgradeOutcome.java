package org.pangrova.operations.enums;

/** Observed outcome of one node upgrade and its optional recovery. */
public enum NodeUpgradeOutcome {
    UPGRADED, FAILED_WITHOUT_ROLLBACK, ROLLED_BACK, ROLLBACK_FAILED
}
