package org.pangrova.worker.exception;

/** The exact Native operation could not enter a permanently sealed or already retired owner. */
public final class NativeOperationRetiredException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public NativeOperationRetiredException(String message) {
        super(message);
    }
}
