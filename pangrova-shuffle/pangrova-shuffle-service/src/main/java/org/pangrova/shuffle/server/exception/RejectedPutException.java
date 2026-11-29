package org.pangrova.shuffle.server.exception;

import org.pangrova.common.api.annotation.Internal;

/** The storage service confirmed that this exact PUT could never publish an object. */
@Internal
public final class RejectedPutException extends RuntimeException {
    public RejectedPutException(String message, Throwable cause) {
        super(message, cause);
    }
}
