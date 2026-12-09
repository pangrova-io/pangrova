package org.pangrova.filesystem.oss.blob.exception;

import java.io.IOException;

/** Signals that an OSS control response exceeded its bounded byte limit. */
public final class OversizedControlResponse extends IOException {
    private static final long serialVersionUID = 1L;

    public OversizedControlResponse() {
        super("OSS control response exceeds its byte limit");
    }
}
