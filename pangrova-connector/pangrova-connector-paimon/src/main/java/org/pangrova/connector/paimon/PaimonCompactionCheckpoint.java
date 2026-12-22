package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

import java.util.concurrent.CancellationException;

/** An invocation-local progress check for decoding and reconciling already admitted metadata. */
final class PaimonCompactionCheckpoint implements Runnable {
    private final Runnable cancelled;
    private final Runnable authority;
    private final Runnable progress = this::consume;
    private int consumed;

    PaimonCompactionCheckpoint(Runnable cancelled, Runnable authority) {
        this.cancelled = cancelled;
        this.authority = authority;
    }

    /** Keep an unrecognized caller's entire checkpoint contract. Only retained sessions opt in. */
    static Runnable progress(Runnable checkpoint) {
        return checkpoint instanceof PaimonCompactionCheckpoint scoped ? scoped.progress : checkpoint;
    }

    /** Parallel SDK streams must never reset another stream's progress counter. */
    static Runnable forStream(Runnable checkpoint) {
        return checkpoint instanceof PaimonCompactionCheckpoint scoped
                ? new PaimonCompactionCheckpoint(scoped.cancelled, scoped.authority) : checkpoint;
    }

    /** Owner and deadline checks remain mandatory at every physical open, page and publication boundary. */
    @Override public void run() {
        requireLocal();
        authority.run();
        consumed = 0;
    }

    private void consume() {
        if (++consumed >= PaimonRetainedFileRead.MAX_BATCH) run();
        else requireLocal();
    }

    private void requireLocal() {
        if (Thread.currentThread().isInterrupted()) throw new CancellationException("Paimon compaction interrupted");
        cancelled.run();
    }
}
