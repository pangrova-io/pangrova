package org.pangrova.coordinator.streaming.enums;

import org.pangrova.common.api.annotation.Internal;

/** Tenant-scoped event task placement at observation time. No task or execution is reserved. */
@Internal
public enum EventWorkerCapacity {
    NOT_APPLICABLE,
    INACTIVE,
    UNOBSERVED,
    DISABLED,
    BACKPRESSURED,
    AVAILABLE
}
