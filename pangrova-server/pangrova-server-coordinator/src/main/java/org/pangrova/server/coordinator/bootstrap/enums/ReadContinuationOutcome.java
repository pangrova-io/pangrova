package org.pangrova.server.coordinator.bootstrap.enums;

/** Result of trying to resume the original ordinary read after task drain. */
public enum ReadContinuationOutcome {
    STARTED,
    UNSUPPORTED,
    TEMPORARILY_UNAVAILABLE
}
