package org.pangrova.filesystem.api.object;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.concurrency.NotThreadSafe;

/**
 * A single-pass, exact-length upload window over borrowed input. SDKs may close this
 * wrapper but must not close, retain or replay the caller's underlying stream.
 */
@Experimental
@NotThreadSafe
public final class ExactUploadStream extends InputStream {
    private static final int MAX_READ_BYTES = 64 * 1024;
    private final InputStream source;
    private long remaining;

    public ExactUploadStream(InputStream source, long size) {
        this.source = Objects.requireNonNull(source, "source");
        if (size < 0) throw new IllegalArgumentException("Upload length must be nonnegative");
        this.remaining = size;
    }

    @Override
    public int read() throws IOException {
        if (remaining == 0) return -1;
        int value = source.read();
        if (value < 0) throw new EOFException("Upload input ended before its declared length");
        remaining--;
        return value;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        int read = source.read(buffer, offset, (int) Math.min(Math.min(remaining, length), MAX_READ_BYTES));
        if (read < 0) throw new EOFException("Upload input ended before its declared length");
        if (read == 0) throw new IOException("Upload input made no progress");
        remaining -= read;
        return read;
    }

    /** Success cannot be accepted unless the SDK consumed the complete declared window. */
    public void requireConsumed() throws IOException {
        if (remaining != 0) throw new EOFException("Upload SDK did not consume the declared length");
    }

    @Override
    public long skip(long count) { return 0; }

    @Override
    public boolean markSupported() { return false; }

    @Override
    public void close() {
        // Borrowed synchronous input remains owned by its caller.
    }
}
