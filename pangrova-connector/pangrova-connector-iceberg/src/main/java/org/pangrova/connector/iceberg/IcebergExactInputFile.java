package org.pangrova.connector.iceberg;

import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ExactObjectRangeWindow;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.EOFException;
import java.io.IOException;
import java.util.Objects;

/** Exact shared-filesystem historical range adapter; both private SDK views use the same stream contract. */
final class IcebergExactInputFile implements InputFile {
    static final int MAX_WINDOW_BYTES = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
    private static final int MAX_STREAMS = 256;
    private static final long MAX_TOTAL_WINDOW_BYTES = 64L * 1024 * 1024;

    static void requireLimits(int windowBytes, int maxStreams) {
        if (windowBytes <= 0 || windowBytes > MAX_WINDOW_BYTES || maxStreams <= 0 || maxStreams > MAX_STREAMS
                || (long) windowBytes * maxStreams > MAX_TOTAL_WINDOW_BYTES) {
            throw new IllegalArgumentException("Iceberg read window exceeds its aggregate limits");
        }
    }

    private final String path;
    private final String relative;
    private final ExactObjectRevision revision;
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final int windowBytes;
    private final LeaseSource leases;
    private final Runnable readCheckpoint;

    IcebergExactInputFile(String path, String relative, ExactObjectRevision revision,
            ObjectLocation location, ObjectStoreAccessor accessor, int windowBytes, LeaseSource leases,
            Runnable readCheckpoint) {
        this.path = path;
        this.relative = relative;
        this.revision = revision;
        this.location = location;
        this.accessor = accessor;
        this.windowBytes = windowBytes;
        this.leases = leases;
        this.readCheckpoint = Objects.requireNonNull(readCheckpoint);
    }

    interface Lease extends AutoCloseable {
        @Override void close();
    }

    interface LeaseSource {
        Lease retainRead();
        default void chargeRange(String uri, long bytes) throws IOException { }
    }

    @Override public long getLength() { return revision.sizeBytes(); }
    @Override public String location() { return path; }

    private void verify() {
        readCheckpoint.run();
        var stat = accessor.statRevision(location, revision);
        readCheckpoint.run();
        if (!relative.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                || stat.size() != revision.sizeBytes()) {
            throw new IllegalStateException("Retained Iceberg object revision differs from its admission");
        }
    }

    @Override
    public boolean exists() {
        try (var lease = leases.retainRead()) {
            try {
                verify();
                return true;
            } catch (PangrovaException missing) {
                if (missing.getErrorCode() == PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) return false;
                throw missing;
            }
        }
    }

    @Override
    public SeekableInputStream newStream() {
        var lease = leases.retainRead();
        try {
            verify();
            return new RetainedStream(revision, lease);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    private final class RetainedStream extends SeekableInputStream {
        private final ExactObjectRevision revision;
        private final Lease lease;
        private byte[] window;
        private ExactObjectRangeWindow response;
        private long position;
        private long windowStart = -1;
        private int windowSize;
        private boolean closed;
        private boolean released;

        private RetainedStream(ExactObjectRevision revision, Lease lease) {
            this.revision = revision;
            this.lease = lease;
            window = new byte[(int) Math.min(windowBytes, revision.sizeBytes())];
        }

        private void requireStream() throws IOException {
            if (closed) throw new IOException("Retained Iceberg stream is closed");
        }

        private boolean containsPosition() {
            return windowStart >= 0 && position >= windowStart && position - windowStart < windowSize;
        }

        private void ensureWindow() throws IOException {
            try {
                // This is the local task stop/deadline check, not a remote
                // authority lookup. It also applies to seeks within a filled window.
                readCheckpoint.run();
                if (containsPosition()) return;
                int count = (int) Math.min(window.length, revision.sizeBytes() - position);
                leases.chargeRange(path, count);
                readCheckpoint.run();
                response = ExactObjectRangeWindow.open(accessor, location, revision, position, count);
                response.readFully(window, 0, count, readCheckpoint);
                try {
                    closeResponse();
                } catch (IOException | RuntimeException | Error failure) {
                    // Retain the original response and lease for an explicit close.
                    closed = true;
                    window = null;
                    throw failure;
                }
                readCheckpoint.run();
                windowStart = position;
                windowSize = count;
            } catch (IOException | RuntimeException | Error failure) {
                if (!closed) {
                    try {
                        close();
                    } catch (IOException | RuntimeException | Error cleanup) {
                        if (cleanup != failure) failure.addSuppressed(cleanup);
                    }
                }
                throw failure;
            }
        }

        @Override
        public synchronized int read() throws IOException {
            requireStream();
            if (position == revision.sizeBytes()) return -1;
            ensureWindow();
            int result = Byte.toUnsignedInt(window[(int) (position - windowStart)]);
            position++;
            return result;
        }

        @Override
        public synchronized int read(byte[] buffer, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, buffer.length);
            requireStream();
            if (length == 0) return 0;
            if (position == revision.sizeBytes()) return -1;
            ensureWindow();
            int start = (int) (position - windowStart);
            int count = Math.min(length, windowSize - start);
            System.arraycopy(window, start, buffer, offset, count);
            position += count;
            return count;
        }

        @Override
        public synchronized long getPos() throws IOException {
            requireStream();
            return position;
        }

        @Override
        public synchronized void seek(long target) throws IOException {
            requireStream();
            if (target < 0 || target > revision.sizeBytes()) {
                throw new EOFException("Seek outside retained Iceberg file");
            }
            position = target;
        }

        @Override
        public synchronized long skip(long count) throws IOException {
            requireStream();
            long skipped = Math.min(Math.max(0, count), revision.sizeBytes() - position);
            position += skipped;
            return skipped;
        }

        @Override
        public synchronized int available() throws IOException {
            requireStream();
            return containsPosition() ? windowSize - (int) (position - windowStart) : 0;
        }

        private void closeResponse() throws IOException {
            if (response != null) {
                response.close();
                response = null;
            }
        }

        @Override
        public synchronized void close() throws IOException {
            if (released) return;
            closed = true;
            window = null;
            closeResponse();
            lease.close();
            released = true;
        }
    }
}
