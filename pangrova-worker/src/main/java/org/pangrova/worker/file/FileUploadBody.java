package org.pangrova.worker.file;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/**
 * Exact HTTP request-body owner. Unlike a provider's borrowed upload window,
 * this body must end at the declared byte count before the last bytes are
 * released to a provider that could commit them. No staging or retry.
 */
final class FileUploadBody extends InputStream {
    private final InputStream source;
    private final Runnable requireCurrent;
    private long remaining;
    private boolean failed;

    FileUploadBody(InputStream source, long length, Runnable requireCurrent) throws IOException {
        this.source = Objects.requireNonNull(source, "FILE request body");
        this.requireCurrent = Objects.requireNonNull(requireCurrent, "FILE grant deadline");
        if (length < 0) throw new IllegalArgumentException("FILE body length must be nonnegative");
        this.remaining = length;
        // Some SDKs never consume a zero-byte body; preflight its actual EOF.
        requireCurrent.run();
        if (remaining == 0) requireEnd();
    }

    @Override
    public int read() throws IOException {
        requireUsable();
        if (remaining == 0) return -1;
        try {
            requireCurrent.run();
            int value = source.read();
            requireCurrent.run();
            if (value < 0) throw new EOFException("FILE request body ended before its declared length");
            remaining--;
            if (remaining == 0) requireEnd();
            return value;
        } catch (IOException | RuntimeException failure) {
            failed = true;
            throw failure;
        }
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        requireUsable();
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        try {
            requireCurrent.run();
            int limit = (int) Math.min(remaining, length);
            int count = source.read(buffer, offset, limit);
            requireCurrent.run();
            if (count < 0) throw new EOFException("FILE request body ended before its declared length");
            if (count == 0 || count > limit) throw new IOException("FILE request body made invalid progress");
            remaining -= count;
            if (remaining == 0) requireEnd();
            return count;
        } catch (IOException | RuntimeException failure) {
            failed = true;
            throw failure;
        }
    }

    private void requireEnd() throws IOException {
        requireCurrent.run();
        int extra = source.read();
        requireCurrent.run();
        if (extra != -1) throw new IOException("FILE request body exceeds its declared length");
    }

    private void requireUsable() throws IOException {
        if (failed) throw new IOException("FILE request body has already failed");
    }

    @Override public long skip(long count) { return 0; }
    @Override public boolean markSupported() { return false; }
    // Jersey owns the request body; the provider's upload window borrows it synchronously.
    @Override public void close() { }
}
