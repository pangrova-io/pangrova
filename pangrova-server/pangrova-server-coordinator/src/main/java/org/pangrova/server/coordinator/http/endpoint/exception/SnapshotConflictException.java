package org.pangrova.server.coordinator.http.endpoint.exception;

/** The same dataset version was already registered with different immutable content. */
public final class SnapshotConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public SnapshotConflictException(String message) {
        super(message);
    }
}
