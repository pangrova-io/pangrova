package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.v2.LanceBlobReadResult;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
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

    /**
     * Read-only seekable view of one admitted extent. Position is relative to its start.
     * One joined page is cached; all actual range fetches, including re-fetch after seek,
     * spend the original extent's byte budget. Cached re-reads spend no more bytes;
     * an uncached read after the budget is spent fails rather than reporting false EOF.
     * A seek alone never reads any bytes. Positions beyond the extent yield EOF without
     * accessing the provider. EOF keeps the operation entered until close because the
     * consumer may seek backwards.
     */
    static SeekableByteChannel openChannel(long size, long offset, long length, int windowBytes, RangeReader read,
            Runnable checkpoint, Runnable release) {
        Objects.requireNonNull(read);
        Objects.requireNonNull(checkpoint);
        Objects.requireNonNull(release);
        requireExtent(size, offset, length, windowBytes);
        return new RangeChannel(size, offset, length, windowBytes, read, checkpoint, release);
    }

    private static ByteString readPage(long size, long offset, int length, RangeReader read) {
        var page = Objects.requireNonNull(read.read(offset, length));
        if (!page.getSdkJoined() || page.getBlobSize() != size || page.getRangeOffset() != offset
                || page.getData().size() != length || page.getEof() != (offset + length == size)) {
            throw new IllegalStateException("Joined Blob page differs from the active transfer extent");
        }
        return page.getData();
    }

    /** Retains at most one fetched joined page and its original operation permit until close. */
    private static final class RangeChannel implements SeekableByteChannel {
        private final long size;
        private final long offset;
        private final long length;
        private final int windowBytes;
        private final RangeReader read;
        private final Runnable checkpoint;
        private final Runnable release;
        private ByteString page = ByteString.EMPTY;
        private long pageStart;
        private long position;
        private long fetched;
        private boolean emptyVerified;
        private boolean closed;

        private RangeChannel(long size, long offset, long length, int windowBytes, RangeReader read,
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
        public synchronized int read(ByteBuffer target) throws IOException {
            Objects.requireNonNull(target);
            requireOpen();
            if (target.isReadOnly()) throw new ReadOnlyBufferException();
            if (!target.hasRemaining()) return 0;
            try {
                checkpoint.run();
                if (position >= length) {
                    if (length == 0 && position == 0 && !emptyVerified) {
                        readPage(size, offset, 0, read);
                        checkpoint.run();
                        emptyVerified = true;
                    }
                    return -1;
                }
                if (page.isEmpty() || position < pageStart || position - pageStart >= page.size()) {
                    // Drop the old window before fetching another. Uncached re-reads
                    // are actual Native reads and consume the original byte allowance.
                    page = ByteString.EMPTY;
                    long remaining = length - fetched;
                    if (remaining == 0) {
                        throw new IOException("Retained Blob channel exhausted its original range read budget");
                    }
                    int count = (int) Math.min(windowBytes, Math.min(length - position, remaining));
                    page = readPage(size, offset + position, count, read);
                    pageStart = position;
                    fetched += count;
                    checkpoint.run();
                }
                int index = (int) (position - pageStart);
                int count = Math.min(target.remaining(), page.size() - index);
                page.substring(index, index + count).copyTo(target);
                position += count;
                return count;
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    close();
                } catch (RuntimeException | Error closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
        }

        @Override
        public synchronized long position() throws IOException {
            requireOpen();
            return position;
        }

        @Override
        public synchronized SeekableByteChannel position(long next) throws IOException {
            requireOpen();
            if (next < 0) throw new IllegalArgumentException("Negative retained Blob seek position");
            position = next;
            return this;
        }

        @Override
        public synchronized long size() throws IOException {
            requireOpen();
            return length;
        }

        @Override
        public synchronized int write(ByteBuffer source) throws IOException {
            requireOpen();
            throw new NonWritableChannelException();
        }

        @Override
        public synchronized SeekableByteChannel truncate(long nextSize) throws IOException {
            requireOpen();
            throw new NonWritableChannelException();
        }

        private void requireOpen() throws ClosedChannelException {
            if (closed) throw new ClosedChannelException();
        }

        @Override
        public synchronized boolean isOpen() {
            return !closed;
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                page = ByteString.EMPTY;
                release.run();
            }
        }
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
        // Logical advancement includes bytes deliberately discarded by skip;
        // only read/transferTo expose joined Native bytes to a consumer.
        private long position;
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
         * Discard a logical span without fetching it. Skipped bytes produce no
         * Native read receipt or application output; the next actual read
         * resumes through the original admitted range owner at its exact offset.
         */
        @Override
        public synchronized long skip(long count) throws IOException {
            requireOpen();
            if (count <= 0 || finished) return 0;
            try {
                checkpoint.run();
                long skipped = Math.min(count, length - position);
                int buffered = (int) Math.min(skipped, page.size() - pageOffset);
                if (buffered > 0) consumed(buffered);
                long unbuffered = skipped - buffered;
                if (unbuffered > 0) {
                    // Any retained page has been consumed or discarded above.
                    // Advance only inside the originally admitted extent.
                    position += unbuffered;
                    if (position == length) finish();
                }
                // For an initially empty EOF range, retain the original
                // actual-SDK-EOF verification on the first real read.
                return skipped;
            } catch (RuntimeException | Error failure) {
                try {
                    close();
                } catch (RuntimeException | Error closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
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
                int next = (int) Math.min(windowBytes, length - position);
                page = readPage(size, offset + position, next, read);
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
            position += count;
            if (position == length) {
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
