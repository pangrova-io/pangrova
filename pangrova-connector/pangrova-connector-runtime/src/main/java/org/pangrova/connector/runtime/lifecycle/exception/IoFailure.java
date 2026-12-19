package org.pangrova.connector.runtime.lifecycle.exception;

import java.io.IOException;

/** Carries connector stream I/O failures across the unchecked boundary. */
public final class IoFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public IoFailure(IOException cause) {
        super(cause);
    }
}
