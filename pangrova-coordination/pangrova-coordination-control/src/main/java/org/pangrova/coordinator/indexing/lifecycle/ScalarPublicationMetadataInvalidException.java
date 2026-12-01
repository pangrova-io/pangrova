package org.pangrova.coordinator.indexing.lifecycle;

/** Proven inconsistent prior scalar metadata; never a transient SQL or source observation failure. */
final class ScalarPublicationMetadataInvalidException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    ScalarPublicationMetadataInvalidException() {
        super("Prior scalar publication differs from its exact retained inventory or manifest transcript");
    }
}
