package org.pangrova.client.http;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpRequest;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** One owned, exact-length source; a publisher cannot reopen it for another mutation attempt. */
final class FilePutSource implements AutoCloseable {
    private static final long MAX_SINGLE_PUT_BYTES = 5L * 1024 * 1024 * 1024;
    private final SeekableByteChannel source;
    private final long size;
    private final int chunkBytes;
    private final Consumer<FilePutSource> release;
    private final AtomicLong remaining;
    private final AtomicBoolean subscribed = new AtomicBoolean();
    private final AtomicBoolean sealed = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<CompletableFuture<?>> exchange = new AtomicReference<>();

    FilePutSource(SeekableByteChannel source, long size, int chunkBytes, Consumer<FilePutSource> release) {
        this.source = Objects.requireNonNull(source, "FILE source");
        this.size = size;
        this.chunkBytes = chunkBytes;
        this.release = Objects.requireNonNull(release);
        remaining = new AtomicLong(size);
    }

    void validate() throws IOException {
        if (size < 0 || size > MAX_SINGLE_PUT_BYTES || !source.isOpen()
                || source.position() != 0 || source.size() != size) {
            throw new IllegalArgumentException("Single FILE PUT requires an exact source at zero, at most 5 GiB");
        }
    }

    long size() {
        return size;
    }

    HttpRequest.BodyPublisher publisher() {
        if (sealed.get()) throw new IllegalStateException("FILE upload source is closed");
        if (size == 0) return HttpRequest.BodyPublishers.noBody();
        var body = HttpRequest.BodyPublishers.ofInputStream(() -> {
            // A null supplier result is the JDK publisher's documented inability to reopen a source.
            if (!subscribed.compareAndSet(false, true) || sealed.get()) return null;
            return new ExactInput();
        });
        return HttpRequest.BodyPublishers.fromPublisher(body, size);
    }

    void bind(CompletableFuture<?> future) {
        exchange.set(future);
        if (sealed.get()) future.cancel(true);
    }

    void verifyComplete() throws IOException {
        if (sealed.get() || remaining.get() != 0 || source.position() != size || source.size() != size) {
            throw FileWire.invalid();
        }
    }

    @Override
    public void close() throws IOException {
        sealed.set(true);
        if (closed.get() || !closing.compareAndSet(false, true)) return;
        try {
            CompletableFuture<?> future = exchange.get();
            if (future != null) future.cancel(true);
            source.close();
            closed.set(true);
            release.accept(this);
        } finally {
            closing.set(false);
        }
    }

    private final class ExactInput extends InputStream {
        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int count = read(one, 0, 1);
            return count < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, target.length);
            if (length == 0) return 0;
            if (sealed.get()) throw new IOException("FILE upload source is closed");
            long left = remaining.get();
            if (left == 0) return -1;
            int maximum = (int) Math.min(Math.min(length, chunkBytes), left);
            int count = source.read(ByteBuffer.wrap(target, offset, maximum));
            if (count <= 0) throw new IOException("FILE upload source ended before its exact length");
            remaining.addAndGet(-count);
            return count;
        }
    }
}
