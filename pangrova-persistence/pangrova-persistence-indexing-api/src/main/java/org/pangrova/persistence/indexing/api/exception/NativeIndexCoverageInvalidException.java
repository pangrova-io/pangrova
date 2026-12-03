package org.pangrova.persistence.indexing.api.exception;

import org.pangrova.common.api.annotation.Internal;

/**
 * A completed durable publication read proved Native index coverage missing or inconsistent.
 * Connection, authorization and other operational failures are not coverage proof failures.
 */
@Internal
public final class NativeIndexCoverageInvalidException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public NativeIndexCoverageInvalidException(String message) {
        super(message);
    }
}
