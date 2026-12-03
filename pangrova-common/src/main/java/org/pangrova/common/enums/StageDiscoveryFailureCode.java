package org.pangrova.common.enums;

/** Stable rejection of a Stage source from positively observed HEAD metadata. */
public enum StageDiscoveryFailureCode {
    STAGE_SOURCE_VERSION_CHANGED,
    STAGE_SOURCE_SIZE_MISMATCH,
    STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE;

    /** Whether the job's terminal code denotes observed exact-source rejection. */
    public static boolean matches(String code) {
        return STAGE_SOURCE_VERSION_CHANGED.name().equals(code) || STAGE_SOURCE_SIZE_MISMATCH.name().equals(code)
                || STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE.name().equals(code);
    }
}
