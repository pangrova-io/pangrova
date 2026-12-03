package org.pangrova.query.api.enums;

/** Stable failure classification for SQL session lifecycle operations. */
public enum SqlSessionFailureReason {
    UNAVAILABLE, REVISION_CONFLICT, MUTATION_CONFLICT, REVISION_LIMIT, OPEN_CONFLICT,
    ACTIVE_QUOTA, RECEIPT_EXPIRED
}
