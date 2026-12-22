package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Physical input supplied by the planner for a table delete. */
@Experimental
public enum DeleteMutationMode {
    COPY_ON_WRITE,
    MATCHED_ROWS,
    /** The protected predicate is evaluated by the exact snapshot reader before publication. */
    STABLE_ROWS;

    public boolean selectsMatches() {
        return this == MATCHED_ROWS || this == STABLE_ROWS;
    }
}
