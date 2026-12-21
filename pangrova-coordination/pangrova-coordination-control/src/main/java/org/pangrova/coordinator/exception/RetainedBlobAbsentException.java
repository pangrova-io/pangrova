package org.pangrova.coordinator.exception;

/** A local check of the retained row population ended the read before any Worker request. */
public final class RetainedBlobAbsentException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public RetainedBlobAbsentException() {
        super("Unknown stable Blob row");
    }
}
