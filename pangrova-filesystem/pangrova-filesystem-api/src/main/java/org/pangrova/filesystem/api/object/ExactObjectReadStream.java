package org.pangrova.filesystem.api.object;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.NotThreadSafe;

/**
 * Owns a response whose required object identity, framing and length have
 * already been admitted by the provider adapter. Consumes only that byte window, never drains
 * abandoned content or probes beyond the declared length. Each bulk read consumes at most
 * 64 KiB directly into the borrowed buffer, even when the caller requests more.
 *
 * <p>Only one thread may read or skip. Another thread may close to cancel that
 * read. Exactly one terminal action will be invoked on the underlying response; close
 * succeeds only once that action has actually completed successfully. A failed or
 * interrupted termination is not evidence of release.</p>
 */
@Internal
@NotThreadSafe
public final class ExactObjectReadStream extends InputStream {
    private static final int MAX_READ_BYTES = 64 * 1024;
    private final InputStream body;
    private final AbortAction abort;
    private final AtomicBoolean closing = new AtomicBoolean();
    private final CompletableFuture<Void> release = new CompletableFuture<>();
    private volatile long remaining;

    /** An owned terminal action supports both provider abort and checked local channel close. */
    @FunctionalInterface
    public interface AbortAction {
        void abort() throws IOException;
    }

    /** Takes ownership of the admitted response and its abort action on successful construction. */
    public ExactObjectReadStream(InputStream body, AbortAction abort, long length) {
        this.body = Objects.requireNonNull(body, "body");
        this.abort = Objects.requireNonNull(abort, "abort");
        if (length < 0) throw new IllegalArgumentException("Read length must be nonnegative");
        remaining = length;
    }

    @Override
    public int read() throws IOException {
        requireOpen();
        if (remaining == 0) return -1;
        try {
            int value = body.read();
            if (value < 0) throw truncated();
            consumed(1);
            return value;
        } catch (IOException | RuntimeException | Error failure) {
            abortOnFailure(failure);
            throw failure;
        }
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        requireOpen();
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        int limit = (int) Math.min(remaining, Math.min(length, MAX_READ_BYTES));
        try {
            int count = body.read(buffer, offset, limit);
            if (count < 0) throw truncated();
            if (count == 0 || count > limit) {
                throw new IOException("Exact object response returned an invalid byte count");
            }
            consumed(count);
            return count;
        } catch (IOException | RuntimeException | Error failure) {
            abortOnFailure(failure);
            throw failure;
        }
    }

    private void consumed(int count) throws IOException {
        requireOpen();
        remaining -= count;
    }

    private static EOFException truncated() {
        return new EOFException("Exact object response ended before its declared length");
    }

    private void abortOnFailure(Throwable failure) {
        if (!closing.compareAndSet(false, true)) return;
        try {
            abort.abort();
            release.complete(null);
        } catch (IOException | RuntimeException | Error cleanup) {
            release.completeExceptionally(cleanup);
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    private void requireOpen() throws IOException {
        if (closing.get()) throw new IOException("Exact object read is closed");
    }

    @Override
    public long skip(long count) throws IOException {
        requireOpen();
        // The default implementation uses our bounded read; never bypass its accounting.
        return super.skip(Math.min(count, remaining));
    }

    @Override
    public void close() throws IOException {
        if (!closing.compareAndSet(false, true)) {
            // Another thread owns termination, or previously failed to establish it.
            // A second close must not turn either condition into a release receipt.
            awaitRelease();
            return;
        }
        try {
            if (remaining == 0) body.close();
            else abort.abort();
            release.complete(null);
        } catch (IOException | RuntimeException | Error failure) {
            release.completeExceptionally(failure);
            throw failure;
        }
    }

    private void awaitRelease() throws IOException {
        try {
            release.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while awaiting exact object release", interrupted);
        } catch (ExecutionException failure) {
            // Use a fresh exception so try-with-resources cannot suppress a read or
            // close failure onto itself. The underlying action is never repeated.
            throw new IOException("Exact object release failed", failure.getCause());
        } catch (CancellationException failure) {
            // Completion with an SDK cancellation exception is also an unproven release.
            throw new IOException("Exact object release failed", failure);
        }
    }
}
