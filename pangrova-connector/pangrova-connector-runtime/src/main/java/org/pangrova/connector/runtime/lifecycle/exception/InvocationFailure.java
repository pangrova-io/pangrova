package org.pangrova.connector.runtime.lifecycle.exception;

/** Unwraps connector invocation failures across the proxy boundary. */
public final class InvocationFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public InvocationFailure(Throwable cause) {
        super(cause);
    }
}
