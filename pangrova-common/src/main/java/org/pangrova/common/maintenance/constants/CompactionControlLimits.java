package org.pangrova.common.maintenance.constants;

/** Shared bounded admission envelope for distributed maintenance control-plane facts. */
public final class CompactionControlLimits {
    /** Immutable canonical request bytes retained by the original task journal. */
    public static final int MAX_CANONICAL_STAGE_BYTES = 65_536;

    private CompactionControlLimits() {}
}
