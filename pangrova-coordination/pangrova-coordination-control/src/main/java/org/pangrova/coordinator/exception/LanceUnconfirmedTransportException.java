package org.pangrova.coordinator.exception;

import java.io.IOException;

/** Original Lance Worker dispatch outcome is unknown after an unconfirmed transport failure. */
public final class LanceUnconfirmedTransportException extends IOException {
    public LanceUnconfirmedTransportException(IOException cause) {
        super("Original Lance Worker dispatch outcome is unknown", cause);
    }
}
