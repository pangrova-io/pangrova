package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/** Shared synchronous exact range body transfer; callers own authorization, budget and provider lifetime. */
@Internal
public final class ExactObjectRangeTransfer {
    public static final int MAX_RANGE_BYTES = 8 * 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

    private ExactObjectRangeTransfer() {}

    /** Pure validation before a caller may reserve bytes or enter the provider. */
    public static void requireRange(ExactObjectRevision revision, long offset, int length, ByteBuffer destination) {
        Objects.requireNonNull(revision);
        Objects.requireNonNull(destination);
        long size = revision.sizeBytes();
        if (offset < 0 || length <= 0 || length > MAX_RANGE_BYTES || offset > size
                || length > size - offset || destination.isReadOnly() || destination.remaining() < length) {
            throw new IllegalArgumentException("Exact object range exceeds its admitted revision or buffer");
        }
    }

    /**
     * Copies one already admitted and charged range with bounded scratch. Closes the exact response
     * before returning the candidate position; the caller commits it only after its own final checkpoint.
     */
    public static int copy(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision,
            long offset, int length, ByteBuffer destination, Runnable checkpoint) throws IOException {
        requireRange(revision, offset, length, destination);
        Objects.requireNonNull(checkpoint);
        checkpoint.run();
        ByteBuffer target = destination.duplicate();
        byte[] buffer = new byte[Math.min(BUFFER_BYTES, length)];
        int remaining = length;
        try (var input = accessor.openRevisionRange(location, revision, offset, length)) {
            while (remaining > 0) {
                checkpoint.run();
                int read = input.read(buffer, 0, Math.min(buffer.length, remaining));
                if (read <= 0 || read > remaining) {
                    throw new IOException("Exact object range body is truncated or invalid");
                }
                target.put(buffer, 0, read);
                remaining -= read;
            }
            if (input.read() != -1) {
                throw new IOException("Exact object range body exceeds its admitted window");
            }
        }
        return target.position();
    }
}
