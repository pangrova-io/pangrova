package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Physical input supplied by the planner for a table delete. */
@Experimental
public enum DeleteMutationMode {
    COPY_ON_WRITE,
    MATCHED_ROWS
}
