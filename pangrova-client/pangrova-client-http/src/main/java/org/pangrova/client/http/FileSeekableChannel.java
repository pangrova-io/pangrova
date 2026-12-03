package org.pangrova.client.http;

import org.pangrova.client.http.file.FileVersion;
import org.pangrova.common.concurrency.GuardedBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/** One bounded current-version read window, adapted to the standard Java read-only channel contract. */
final class FileSeekableChannel implements SeekableByteChannel {
    private static final int MAX_BYTES = 8 * 1024 * 1024;
    private final FileClient files;
    private final FileVersion version;
    private final int windowBytes;
    private final int maxReadBytes;
    private final ReentrantLock cursorLock = new ReentrantLock();
    private final AtomicBoolean sealed = new AtomicBoolean();
    private final AtomicReference<FileRangeReader> active = new AtomicReference<>();
    private final Object cacheLock = new Object();
    @GuardedBy("cacheLock")
    private Window window;
    @GuardedBy("cursorLock")
    private long position;

    FileSeekableChannel(FileClient files, FileVersion version, int windowBytes, int maxReadBytes) {
        this.files = Objects.requireNonNull(files);
        this.version = Objects.requireNonNull(version, "Observed FILE version");
        if (windowBytes < 1 || windowBytes > MAX_BYTES || maxReadBytes < 1 || maxReadBytes > MAX_BYTES) {
            throw new IllegalArgumentException("FILE seekable window and read limits must be between 1 byte and 8 MiB");
        }
        this.windowBytes = windowBytes;
        this.maxReadBytes = maxReadBytes;
    }

    @Override
    public int read(ByteBuffer destination) throws IOException {
        Objects.requireNonNull(destination, "FILE destination");
        cursorLock.lock();
        try {
            requireOpen();
            if (destination.isReadOnly()) throw new ReadOnlyBufferException();
            if (!destination.hasRemaining()) return 0;
            if (position >= version.size()) return -1;
            Window current = windowAt(position);
            int offset = (int) (position - current.start);
            int count = Math.min(maxReadBytes, Math.min(destination.remaining(), current.bytes.length - offset));
            requireOpen();
            destination.put(current.bytes, offset, count);
            position += count;
            return count;
        } finally {
            cursorLock.unlock();
        }
    }

    private Window windowAt(long requested) throws IOException {
        synchronized (cacheLock) {
            if (window != null && window.contains(requested)) return window;
            // One live cached allocation; do not retain the previous window during transfer.
            window = null;
        }
        long start = requested - requested % windowBytes;
        int length = (int) Math.min(windowBytes, version.size() - start);
        Window fetched = fetch(start, length);
        synchronized (cacheLock) {
            requireOpen();
            window = fetched;
            return fetched;
        }
    }

    private Window fetch(long start, int length) throws IOException {
        if (active.get() != null) {
            throw new IOException("FILE seekable window cleanup is retained; close before continuing");
        }
        byte[] bytes = new byte[length];
        FileRangeReader reader;
        try {
            reader = Objects.requireNonNull(files.openRange(version, start, start + length), "FILE range reader");
        } catch (RuntimeException failure) {
            requireOpen();
            throw new IOException("FILE seekable window could not open", failure);
        }
        active.set(reader);
        try (reader) {
            requireOpen();
            int copied = 0;
            while (copied < length) {
                int count = reader.read(bytes, copied, length - copied);
                if (count <= 0) throw new IOException("FILE seekable window ended before its exact length");
                copied += count;
            }
            requireOpen();
        } catch (RuntimeException failure) {
            requireOpen();
            throw new IOException("FILE seekable window could not complete", failure);
        } finally {
            if (reader.isClosed()) active.compareAndSet(reader, null);
        }
        return new Window(start, bytes);
    }

    @Override
    public long position() throws IOException {
        cursorLock.lock();
        try {
            requireOpen();
            return position;
        } finally {
            cursorLock.unlock();
        }
    }

    @Override
    public SeekableByteChannel position(long next) throws IOException {
        if (next < 0) throw new IllegalArgumentException("Negative FILE seek position");
        cursorLock.lock();
        try {
            requireOpen();
            position = next;
            return this;
        } finally {
            cursorLock.unlock();
        }
    }

    @Override
    public long size() throws IOException {
        requireOpen();
        return version.size();
    }

    @Override
    public int write(ByteBuffer source) throws IOException {
        requireOpen();
        throw new NonWritableChannelException();
    }

    @Override
    public SeekableByteChannel truncate(long size) throws IOException {
        requireOpen();
        throw new NonWritableChannelException();
    }

    @Override
    public boolean isOpen() {
        return !sealed.get() && files.isOpen();
    }

    private void requireOpen() throws ClosedChannelException {
        if (!isOpen()) throw new ClosedChannelException();
    }

    @Override
    public void close() throws IOException {
        sealed.set(true);
        synchronized (cacheLock) {
            window = null;
        }
        FileRangeReader reader = active.get();
        if (reader != null) {
            try {
                reader.close();
                if (!reader.isClosed()) throw new IOException("FILE seekable window close is still pending");
                active.compareAndSet(reader, null);
            } catch (RuntimeException failure) {
                throw new IOException("FILE seekable window cleanup is retained; retry close", failure);
            }
        }
        files.release(this);
    }

    private static final class Window {
        private final long start;
        private final byte[] bytes;

        private Window(long start, byte[] bytes) {
            this.start = start;
            this.bytes = bytes;
        }

        private boolean contains(long requested) {
            return requested >= start && requested - start < bytes.length;
        }
    }
}
