package org.pangrova.connector.paimon;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.LongConsumer;

/** One already issued Worker grant, shared by all of its original SDK and independent readback streams. */
final class PaimonStageReadBudget implements LongConsumer {
    private final long limit;
    private long charged;

    PaimonStageReadBudget(long limit) {
        if (limit <= 0) throw new IllegalArgumentException("Paimon original Worker read grant is absent");
        this.limit = limit;
    }

    /** Charge before the provider is entered. A failed, discarded or repeated range is never refunded. */
    @Override public synchronized void accept(long bytes) {
        if (bytes <= 0) throw new IllegalArgumentException("Paimon Worker range must be positive");
        if (bytes > limit - charged) {
            throw new UncheckedIOException(new IOException("Paimon original Worker cumulative read grant exceeded"));
        }
        charged += bytes;
    }

    synchronized long charged() { return charged; }
}
