package org.pangrova.coordinator.exception;

/** Proven inconsistent prior scalar metadata; never a transient SQL or source observation failure. */
public final class ScalarPublicationMetadataInvalidException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public ScalarPublicationMetadataInvalidException() {
        super("Prior scalar publication differs from its exact retained inventory or manifest transcript");
    }
}
