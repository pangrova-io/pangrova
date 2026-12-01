package org.pangrova.common.file;

/** Stable positive observation of an exact Stage source precondition mismatch. */
public enum StageDiscoveryFailureCode {
    STAGE_SOURCE_VERSION_CHANGED,
    STAGE_SOURCE_SIZE_MISMATCH;

    /** Whether the job's terminal code denotes observed exact-source rejection. */
    public static boolean matches(String code) {
        return STAGE_SOURCE_VERSION_CHANGED.name().equals(code) || STAGE_SOURCE_SIZE_MISMATCH.name().equals(code);
    }
}
