package org.pangrova.persistence.catalog.api.exception;

/** The same dataset version was already registered with different immutable content. */
public final class LanceSnapshotConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public LanceSnapshotConflictException(String message) {
        super(message);
    }
}
