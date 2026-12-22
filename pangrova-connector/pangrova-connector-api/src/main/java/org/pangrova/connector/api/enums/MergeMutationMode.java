package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Physical input supplied by the planner for a table merge. */
@Experimental
public enum MergeMutationMode {
    COPY_ON_WRITE,
    ORDERED_ACTIONS
}
