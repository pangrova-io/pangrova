package org.pangrova.server.coordinator.http.enums;

import org.pangrova.common.api.annotation.Internal;

/** Terminal outcome of a suspended HTTP query status observer. */
@Internal
public enum QueryWaitOutcome {
    CHANGED,
    TIMEOUT,
    DISCONNECTED,
    DUPLICATE,
    LIMIT,
    CLOSED,
    FAILED,
    EXECUTOR_REJECTED
}
