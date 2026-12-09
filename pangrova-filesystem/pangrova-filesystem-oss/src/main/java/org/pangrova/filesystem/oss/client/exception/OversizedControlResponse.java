package org.pangrova.filesystem.oss.client.exception;

import java.io.IOException;

/** Signals that an OSS control response exceeded its bounded byte limit. */
public final class OversizedControlResponse extends IOException {
    private static final long serialVersionUID = 1L;
    private static final int MAX_CAUSE_DEPTH = 16;

    public OversizedControlResponse() {
        super("OSS control response exceeds its byte limit");
    }

    /** Only a successful control response exceeded the existing buffer budget. */
    public static boolean isCause(Throwable failure) {
        if (Thread.currentThread().isInterrupted()) return false;
        for (int depth = 0; failure != null && depth < MAX_CAUSE_DEPTH; depth++, failure = failure.getCause()) {
            if (failure instanceof InterruptedException) return false;
            if (failure instanceof OversizedControlResponse) return true;
        }
        return false;
    }
}
