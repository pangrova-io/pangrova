package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/**
 * One bounded, admitted exact-object response. The calling domain owns the
 * provider and holds its read lease until the window's close succeeds.
 * This does not choose whether a format buffers the window or streams it.
 */
@Internal
@NotThreadSafe
public final class ExactObjectRangeWindow implements AutoCloseable {
    private final InputStream input;
    private int remaining;
    private boolean closing;
    private boolean released;

    private ExactObjectRangeWindow(InputStream input, int length) {
        this.input = Objects.requireNonNull(input);
        remaining = length;
    }

    /** Opens one nonempty bounded range of an already admitted exact revision. */
    public static ExactObjectRangeWindow open(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, long offset, int length) throws IOException {
        if (offset < 0 || length <= 0 || length > ExactObjectRangeTransfer.MAX_RANGE_BYTES
                || offset > revision.sizeBytes() || length > revision.sizeBytes() - offset) {
            throw new IllegalArgumentException("Exact object read window exceeds its admitted revision");
        }
        if (!accessor.supportsExactVersionReads()) {
            throw new UnsupportedOperationException("Exact object read window requires versioned reads");
        }
        location.requireRevisionPath(accessor.storageType(), revision);
        return new ExactObjectRangeWindow(accessor.openRevisionRange(location, revision, offset, length), length);
    }

    /** Read a prefix of this window without crossing its byte bound. */
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        if (closing) throw new IOException("Exact object read window is closed");
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        int limit = Math.min(length, remaining);
        int count = input.read(buffer, offset, limit);
        if (count <= 0 || count > limit) {
            throw new EOFException("Exact object read window ended prematurely or returned an invalid count");
        }
        remaining -= count;
        return count;
    }

    /** All admitted bytes have been consumed; does not assert successful release. */
    public boolean complete() {
        return remaining == 0;
    }

    /** Complete the unread window into a caller-owned buffer; close before using the bytes. */
    public void readFully(byte[] buffer, int offset, int length) throws IOException {
        readFully(buffer, offset, length, () -> {});
    }

    /** Check local cancellation between physical reads. The caller still owns response close. */
    public void readFully(byte[] buffer, int offset, int length, Runnable checkpoint) throws IOException {
        Objects.requireNonNull(checkpoint);
        Objects.checkFromIndexSize(offset, length, buffer.length);
        if (length != remaining) throw new IllegalArgumentException("Buffer must cover the unread exact window");
        int copied = 0;
        checkpoint.run();
        while (copied < length) {
            copied += read(buffer, offset + copied, Math.min(64 * 1024, length - copied));
            checkpoint.run();
        }
        if (input.read() != -1) throw new IOException("Exact object response exceeded its admitted window");
        checkpoint.run();
    }

    /**
     * A failed close leaves the response owned. A later close must consult the
     * same response, which alone can establish whether its release succeeded.
     */
    @Override
    public void close() throws IOException {
        if (released) return;
        closing = true;
        input.close();
        released = true;
    }
}
