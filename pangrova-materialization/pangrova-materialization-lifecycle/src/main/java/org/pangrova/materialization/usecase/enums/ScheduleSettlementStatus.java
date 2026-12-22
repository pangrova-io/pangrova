package org.pangrova.materialization.usecase.enums;

/** Outcome of the repository's conditional schedule transition. */
public enum ScheduleSettlementStatus {
    SETTLED,
    CLAIM_LOST,
    /** Local scheduling admission ended before the callback; the original durable lease remains. */
    OWNER_INACTIVE
}
