package org.pangrova.common.exception;

import org.pangrova.common.enums.PangrovaErrorCode;

/**
 * Thrown when admitting an active stream would exceed the per-tenant limit.
 */
public final class StreamQuotaExceededException extends PangrovaException {

    public StreamQuotaExceededException(PangrovaErrorCode errorCode, String message) {
        super(errorCode, message);
    }

    public StreamQuotaExceededException(PangrovaErrorCode errorCode, String message, Throwable cause) {
        super(errorCode, message, cause);
    }
}
