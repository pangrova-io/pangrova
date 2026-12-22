package org.pangrova.persistence.query.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Outcomes of an authoritative drain check under the current execution fence. */
@Experimental
public enum RecoveredTaskDrainOutcome {
    LOST_CLAIM,
    NO_SQL_EVIDENCE,
    MISSING_ISSUANCE,
    PENDING_COORDINATOR_STATEMENT,
    PENDING_RECEIPTS,
    PENDING_WRITE,
    CONFIRMED
}
