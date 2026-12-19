package org.pangrova.testing.testkit.enums;

/** Outcome of a controlled pause before the versioned OSS fixture responds. */
public enum OssResponseHoldPhase {
    HELD,
    RELEASED,
    TIMED_OUT,
    CLOSED_EARLY
}
