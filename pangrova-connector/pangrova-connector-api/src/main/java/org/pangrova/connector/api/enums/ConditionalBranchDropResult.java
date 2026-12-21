package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Outcome of a branch removal conditioned on its observed snapshot ID. */
@Experimental
public enum ConditionalBranchDropResult {
    DROPPED,
    /** The checked branch still has an unexpired explicit reference lifetime. No commit was attempted. */
    RETAINED,
    REF_CHANGED,
    RETRYABLE_CONFLICT,
    COMMIT_STATE_UNKNOWN,
    FAILED
}
