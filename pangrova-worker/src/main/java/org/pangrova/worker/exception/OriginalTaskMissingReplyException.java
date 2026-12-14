package org.pangrova.worker.exception;

/** No original task reply bytes arrived; only the original journal can establish a committed receipt. */
public final class OriginalTaskMissingReplyException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public OriginalTaskMissingReplyException(Throwable cause) {
        super("Original task outcome unknown", cause);
    }
}
