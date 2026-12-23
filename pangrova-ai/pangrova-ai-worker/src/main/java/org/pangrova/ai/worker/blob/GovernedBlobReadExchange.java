package org.pangrova.ai.worker.blob;

import org.pangrova.ai.api.invocation.ClientExchange;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CountDownLatch;

/** Owns one task-scoped inline FILE read without issuing or charging an AI model send. */
final class GovernedBlobReadExchange implements ClientExchange {
    private final Thread reader = Thread.currentThread();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final CountDownLatch cancellationFinished = new CountDownLatch(1);
    private volatile boolean cancelled;
    private ExactObjectReadStream exactResponse;
    private Runnable openingAbort;
    private IOException cancellationFailure;

    void attach(InputStream response) throws IOException {
        synchronized (this) {
            if (!cancelled) {
                openingAbort = null;
                if (response instanceof ExactObjectReadStream exact) exactResponse = exact;
                return;
            }
        }
        // The synchronous storage open may only return after cancellation was requested.
        response.close();
        requireActive();
    }

    void bindOpeningAbort(Runnable abort) {
        synchronized (this) {
            if (!cancelled) {
                if (openingAbort != null) {
                    throw new IllegalStateException("A governed FILE read already owns its opening request");
                }
                openingAbort = abort;
                return;
            }
        }
        abort.run();
    }

    boolean cancelled() {
        return cancelled;
    }

    void requireActive() throws IOException {
        if (cancelled) throw new IOException("Governed FILE read was cancelled");
    }

    @Override
    public void cancel() {
        ExactObjectReadStream response;
        Runnable pending;
        synchronized (this) {
            if (cancelled) return;
            cancelled = true;
            response = exactResponse;
            pending = openingAbort;
        }
        try {
            if (response != null) {
                response.close();
            } else if (pending != null) {
                pending.run();
            }
        } catch (IOException | RuntimeException failure) {
            synchronized (this) {
                cancellationFailure = new IOException("Could not close the governed FILE provider response", failure);
            }
        } finally {
            cancellationFinished.countDown();
        }
    }

    void finish() {
        terminated.countDown();
    }

    @Override
    public void awaitTermination() {
        if (Thread.currentThread() == reader && terminated.getCount() != 0) {
            throw new IllegalStateException("A governed FILE reader cannot join itself");
        }
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    terminated.await();
                    if (cancelled) cancellationFinished.await();
                    break;
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
            synchronized (this) {
                if (cancellationFailure != null) {
                    throw new IllegalStateException("Governed FILE cancellation did not verify provider cleanup",
                            cancellationFailure);
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
