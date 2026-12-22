package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/** Eligibility for a new realtime CDC batch, independent of recovery of a previously issued intent. */
@Experimental
public enum RealtimeCdcWriteQualification {
    READY,
    /** The target declaration or generation cannot support this stream. */
    UNSUPPORTED_TARGET,
    /** The target is supported, but its qualified publishing runtime is unavailable. */
    RUNTIME_UNAVAILABLE
}
