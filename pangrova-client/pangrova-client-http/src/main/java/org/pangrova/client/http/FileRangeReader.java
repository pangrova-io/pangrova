package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.client.exception.PangrovaConnectionException;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** One bounded, non-replayable FILE read. Close it on early stop; concurrent reads are not supported. */
public final class FileRangeReader implements AutoCloseable {
    private final InputStream input;
    private final int chunkBytes;
    private final long startNanos;
    private final long budgetNanos;
    private final Instant grantExpiry;
    private final Consumer<FileRangeReader> release;
    private final AtomicBoolean sealed = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private volatile boolean closed;
    private volatile ScheduledFuture<?> deadline;
    private volatile boolean timedOut;
    private long remaining;

    FileRangeReader(InputStream input, long expected, int chunkBytes, long startNanos,
            long budgetNanos, Instant grantExpiry, Consumer<FileRangeReader> release) {
        this.input = Objects.requireNonNull(input);
        this.remaining = expected;
        this.chunkBytes = chunkBytes;
        this.startNanos = startNanos;
        this.budgetNanos = budgetNanos;
        this.grantExpiry = Objects.requireNonNull(grantExpiry);
        this.release = Objects.requireNonNull(release);
    }

    void arm(ScheduledFuture<?> task) {
        deadline = task;
        if (sealed.get()) task.cancel(false);
    }

    void expire() {
        timedOut = true;
        closeQuietly();
    }

    /** Reads at most the configured chunk limit into caller-owned memory; -1 marks exact completion. */
    public int read(byte[] target, int offset, int length) {
        Objects.requireNonNull(target, "FILE destination buffer");
        Objects.checkFromIndexSize(offset, length, target.length);
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        requireLive();
        int maximum = (int) Math.min(Math.min(length, chunkBytes), remaining);
        try {
            int count = input.read(target, offset, maximum);
            requireLive();
            if (count <= 0) {
                throw BoundedHttpExchange.invalidResponse(HttpExchangePurpose.FILE,
                        "FILE response ended before its exact range", -1);
            }
            remaining -= count;
            if (remaining == 0) close();
            return count;
        } catch (IOException failure) {
            closeQuietly();
            if (timedOut) throw BoundedHttpExchange.timeout(HttpExchangePurpose.FILE, failure);
            throw new PangrovaConnectionException(ClientFailureCode.FILE_STREAM_FAILED.code(),
                    "FILE stream could not complete", failure);
        } catch (RuntimeException failure) {
            closeQuietly();
            throw failure;
        }
    }

    /** Copies through one bounded buffer, without closing the caller's destination or accumulating the file. */
    public long transferTo(OutputStream output) throws IOException {
        Objects.requireNonNull(output, "FILE destination");
        if (remaining == 0) return 0;
        byte[] buffer = new byte[chunkBytes];
        long transferred = 0;
        try {
            int size;
            while ((size = read(buffer, 0, buffer.length)) >= 0) {
                output.write(buffer, 0, size);
                transferred += size;
            }
            return transferred;
        } catch (IOException | RuntimeException failure) {
            closeQuietly();
            throw failure;
        }
    }

    private void requireLive() {
        if (timedOut || budgetNanos - (System.nanoTime() - startNanos) <= 0
                || !Instant.now().isBefore(grantExpiry)) {
            expire();
            throw BoundedHttpExchange.timeout(HttpExchangePurpose.FILE);
        }
        if (sealed.get()) throw new IllegalStateException("FILE range is closed");
    }

    boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        sealed.set(true);
        ScheduledFuture<?> task = deadline;
        if (task != null) task.cancel(false);
        if (closed || !closing.compareAndSet(false, true)) return;
        try {
            if (!closed) {
                input.close();
                closed = true;
                release.accept(this);
            }
        } catch (IOException failure) {
            throw new PangrovaConnectionException(ClientFailureCode.FILE_STREAM_CLOSE_FAILED.code(),
                    "FILE stream close failed; retry close", failure);
        } finally {
            closing.set(false);
        }
    }

    private void closeQuietly() {
        try {
            close();
        } catch (RuntimeException ignored) {
            // Preserve the primary sanitized failure; the exact reader is already sealed.
        }
    }
}
