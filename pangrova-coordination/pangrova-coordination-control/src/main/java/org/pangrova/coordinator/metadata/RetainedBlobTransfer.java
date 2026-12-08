package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.v2.LanceBlobReadResult;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/** A single bounded media transfer over already admitted, exact Native range requests. */
final class RetainedBlobTransfer {
    @FunctionalInterface
    interface RangeReader {
        LanceBlobReadResult read(long offset, int length);
    }

    private RetainedBlobTransfer() {}

    /** The sink remains caller-owned; a failed range or sink write propagates without automatic replay. */
    static long copy(long size, long offset, long length, int windowBytes,
            RangeReader read, OutputStream sink) throws IOException {
        Objects.requireNonNull(read);
        Objects.requireNonNull(sink);
        requireExtent(size, offset, length, windowBytes);
        long copied = 0;
        do {
            int count = (int) Math.min(windowBytes, length - copied);
            long position = offset + copied;
            var page = Objects.requireNonNull(read.read(position, count));
            if (!page.getSdkJoined() || page.getBlobSize() != size || page.getRangeOffset() != position
                    || page.getData().size() != count || page.getEof() != (position + count == size)) {
                throw new IllegalStateException("Joined Blob page differs from the active transfer extent");
            }
            page.getData().writeTo(sink);
            copied += count;
        } while (copied < length);
        return copied;
    }

    private static void requireExtent(long size, long offset, long length, int windowBytes) {
        if (size < 0 || offset < 0 || offset > size || length < 0 || length > size - offset
                || (length == 0 && offset != size)
                || windowBytes < 1 || windowBytes > NativeLanceBlobCodec.MAX_RANGE_BYTES) {
            throw new IllegalArgumentException("Retained Blob transfer requires an exact bounded range");
        }
    }
}
