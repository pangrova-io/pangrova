package org.pangrova.streaming.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Explicit, independently qualified sink semantics of one CDC stream. */
@Experimental
public enum CdcTargetKind {
    BUSINESS_ROWS,
    EVENT_TABLE
}
