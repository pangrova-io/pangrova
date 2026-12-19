package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** The original row-action channel; its ordinal is never a table data column. */
@Experimental
public enum RowMutationAction {
    DELETE(0, 0), UPDATE_AFTER(1, 1), INSERT(2, 1);

    private final int code;
    private final int phase;

    RowMutationAction(int code, int phase) {
        this.code = code;
        this.phase = phase;
    }

    public int code() { return code; }
    /** Retractions precede all additions when one original task changes keys. */
    public int phase() { return phase; }

    /** Decodes the exact typed action emitted by the ordinary mutation planner. */
    public static RowMutationAction fromCode(int code) {
        return switch (code) {
            case 0 -> DELETE;
            case 1 -> UPDATE_AFTER;
            case 2 -> INSERT;
            default -> throw new IllegalArgumentException("Unknown original row mutation action");
        };
    }
}
