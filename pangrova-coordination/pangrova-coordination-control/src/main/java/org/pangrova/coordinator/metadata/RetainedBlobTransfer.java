package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.v2.LanceBlobReadResult;

import java.io.IOException;
import java.io.InputStream;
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
            readPage(size, position, count, read).writeTo(sink);
            copied += count;
        } while (copied < length);
        return copied;
    }

    /** Open a lazy range stream; the caller transfers its already entered operation permit on success. */
    static InputStream open(long size, long offset, long length, int windowBytes, RangeReader read,
            Runnable checkpoint, Runnable release) {
        Objects.requireNonNull(read);
        Objects.requireNonNull(checkpoint);
        Objects.requireNonNull(release);
        requireExtent(size, offset, length, windowBytes);
        return new RangeStream(size, offset, length, windowBytes, read, checkpoint, release);
    }

    private static ByteString readPage(long size, long offset, int length, RangeReader read) {
        var page = Objects.requireNonNull(read.read(offset, length));
        if (!page.getSdkJoined() || page.getBlobSize() != size || page.getRangeOffset() != offset
                || page.getData().size() != length || page.getEof() != (offset + length == size)) {
            throw new IllegalStateException("Joined Blob page differs from the active transfer extent");
        }
        return page.getData();
    }

    /**
     * Only one already joined bounded range is retained. Reads and close are serialized so
     * close cannot release the operation while a Native call is still entered.
     */
    private static final class RangeStream extends InputStream {
        private final long size;
        private final long offset;
        private final long length;
        private final int windowBytes;
        private final RangeReader read;
        private final Runnable checkpoint;
        private final Runnable release;
        private ByteString page = ByteString.EMPTY;
        private int pageOffset;
        private long delivered;
        private boolean finished;
        private boolean closed;
        private boolean released;

        private RangeStream(long size, long offset, long length, int windowBytes, RangeReader read,
                Runnable checkpoint, Runnable release) {
            this.size = size;
            this.offset = offset;
            this.length = length;
            this.windowBytes = windowBytes;
            this.read = read;
            this.checkpoint = checkpoint;
            this.release = release;
        }

        @Override
        public synchronized int read() throws IOException {
            if (!prepareRead()) return -1;
            int result = Byte.toUnsignedInt(page.byteAt(pageOffset));
            consumed(1);
            return result;
        }

        @Override
        public synchronized int read(byte[] target, int targetOffset, int count) throws IOException {
            Objects.checkFromIndexSize(targetOffset, count, target.length);
            requireOpen();
            if (count == 0) return 0;
            if (!prepareRead()) return -1;
            int copied = Math.min(count, page.size() - pageOffset);
            page.substring(pageOffset, pageOffset + copied).copyTo(target, targetOffset);
            consumed(copied);
            return copied;
        }

        /**
         * Deliver complete joined pages directly to a synchronous consumer, without the
         * default InputStream intermediate buffer. The retained operation remains entered
         * until each sink write completes, including the final partial page.
         */
        @Override
        public long transferTo(OutputStream sink) throws IOException {
            Objects.requireNonNull(sink);
            long transferred = 0;
            int count;
            while ((count = transferPage(sink)) >= 0) {
                transferred += count;
            }
            return transferred;
        }

        private synchronized int transferPage(OutputStream sink) throws IOException {
            if (!prepareRead()) return -1;
            int count = page.size() - pageOffset;
            try {
                page.substring(pageOffset).writeTo(sink);
            } catch (IOException | RuntimeException | Error failure) {
                // A partially delivered page cannot be replayed automatically.
                try {
                    close();
                } catch (RuntimeException | Error closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
            consumed(count);
            return count;
        }

        private boolean prepareRead() throws IOException {
            requireOpen();
            if (finished) return false;
            try {
                checkpoint.run();
                if (pageOffset < page.size()) return true;
                int next = (int) Math.min(windowBytes, length - delivered);
                page = readPage(size, offset + delivered, next, read);
                pageOffset = 0;
                // A zero extent at the exact end still verifies the SDK EOF once.
                if (next == 0) {
                    finish();
                    return false;
                }
                checkpoint.run();
                return true;
            } catch (RuntimeException | Error failure) {
                try {
                    close();
                } catch (RuntimeException | Error closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
        }

        private void consumed(int count) {
            pageOffset += count;
            delivered += count;
            if (delivered == length) {
                finish();
            } else if (pageOffset == page.size()) {
                page = ByteString.EMPTY;
                pageOffset = 0;
            }
        }

        private void requireOpen() throws IOException {
            if (closed) throw new IOException("Retained Blob stream is closed");
        }

        private void finish() {
            finished = true;
            releasePageAndPermit();
        }

        @Override
        public synchronized int available() throws IOException {
            requireOpen();
            return page.size() - pageOffset;
        }

        @Override
        public synchronized void close() {
            closed = true;
            releasePageAndPermit();
        }

        private void releasePageAndPermit() {
            page = ByteString.EMPTY;
            pageOffset = 0;
            if (!released) {
                released = true;
                release.run();
            }
        }
    }

    private static void requireExtent(long size, long offset, long length, int windowBytes) {
        if (size < 0 || offset < 0 || offset > size || length < 0 || length > size - offset
                || (length == 0 && offset != size)
                || windowBytes < 1 || windowBytes > NativeLanceBlobCodec.MAX_RANGE_BYTES) {
            throw new IllegalArgumentException("Retained Blob transfer requires an exact bounded range");
        }
    }
}
