package org.pangrova.connector.paimon;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.LongConsumer;

/** One already issued Worker grant, shared by all of its original SDK and independent readback streams. */
final class PaimonStageReadBudget implements LongConsumer {
    private final long limit;
    private long charged;
    private long held;

    PaimonStageReadBudget(long limit) {
        if (limit <= 0) throw new IllegalArgumentException("Paimon original Worker read grant is absent");
        this.limit = limit;
    }

    /** Charge before the provider is entered. A failed, discarded or repeated range is never refunded. */
    @Override public synchronized void accept(long bytes) {
        if (bytes <= 0) throw new IllegalArgumentException("Paimon Worker range must be positive");
        if (bytes > available()) {
            throw new UncheckedIOException(new IOException("Paimon original Worker cumulative read grant exceeded"));
        }
        charged += bytes;
    }

    synchronized long charged() { return charged; }

    /**
     * Hold the frozen local draft's exact bytes before an original PUT.
     * Only the subsequent independent provider ranges are charged.
     */
    synchronized Readback reserveReadback(long bytes) throws IOException {
        if (bytes < 0) throw new IllegalArgumentException("Negative Paimon output readback size");
        if (bytes > available()) {
            throw new IOException("Paimon original Worker grant cannot verify the complete output");
        }
        held += bytes;
        return new Readback(bytes);
    }

    private long available() { return limit - charged - held; }

    /** A synchronous exact output verification, sharing the parent meter with SDK reads. */
    final class Readback implements LongConsumer, AutoCloseable {
        private long remaining;
        private boolean closed;

        private Readback(long bytes) { remaining = bytes; }

        @Override public void accept(long bytes) {
            synchronized (PaimonStageReadBudget.this) {
                if (closed || bytes <= 0 || bytes > remaining) {
                    throw new IllegalStateException("Paimon output range differs from its frozen readback");
                }
                remaining -= bytes;
                held -= bytes;
                charged += bytes;
            }
        }

        void requireComplete() {
            synchronized (PaimonStageReadBudget.this) {
                if (closed || remaining != 0) {
                    throw new IllegalStateException("Paimon output readback did not charge its full frozen bytes");
                }
            }
        }

        @Override public void close() {
            synchronized (PaimonStageReadBudget.this) {
                if (!closed) {
                    // Release only bytes that never reached the original range charging point. A charged range
                    // remains charged, even when its next checkpoint or provider read fails.
                    held -= remaining;
                    remaining = 0;
                    closed = true;
                }
            }
        }
    }
}
