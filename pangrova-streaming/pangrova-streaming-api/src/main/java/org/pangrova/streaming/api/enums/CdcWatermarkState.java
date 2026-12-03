package org.pangrova.streaming.api.enums;

/** Eligibility and progress of the durable CDC watermark policy. */
public enum CdcWatermarkState {
    INITIALIZING, ACTIVE, BLOCKED_UNKNOWN, BLOCKED_LATE, BLOCKED_SOURCE_CHANGED, BLOCKED_COVERAGE;

    public boolean blocked() {
        return this != INITIALIZING && this != ACTIVE;
    }
}
