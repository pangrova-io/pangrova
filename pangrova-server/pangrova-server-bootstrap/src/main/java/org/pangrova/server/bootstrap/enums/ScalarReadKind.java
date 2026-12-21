package org.pangrova.server.bootstrap.enums;

/** Selected-read wire profile chosen by one independently signed bootstrap cohort. */
public enum ScalarReadKind {
    SINGLE,
    OSS_SINGLE,
    EXACT_TWO,
    EXACT_THREE,
    EXACT_TWO_RESIDUAL
}
