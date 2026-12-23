package org.pangrova.client.http;

import org.pangrova.client.http.file.MultipartLimits;
import org.pangrova.client.http.file.MultipartSourceManifest;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.http.HttpRequest;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/** One owned, exact-length source; a publisher cannot reopen it for another mutation attempt. */
final class FileUploadSource implements AutoCloseable {
    static final long MAX_SINGLE_PUT_BYTES = 5L * 1024 * 1024 * 1024;
    private static final int MAX_WIRE_CHUNK_BYTES = 64 * 1024;
    private final SeekableByteChannel source;
    private final long totalSize;
    private final long start;
    private final long size;
    private final long maxSourceSize;
    private final String expectedDigest;
    private final MessageDigest digest;
    private final int chunkBytes;
    private final Consumer<FileUploadSource> release;
    private final AtomicLong remaining;
    private final AtomicBoolean subscribed = new AtomicBoolean();
    private final FileRequestLifetime lifetime = new FileRequestLifetime();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    FileUploadSource(SeekableByteChannel source, long totalSize, long start, long size, long maxSourceSize,
            int chunkBytes, String expectedDigest, Consumer<FileUploadSource> release) {
        this.source = Objects.requireNonNull(source, "FILE source");
        this.totalSize = totalSize;
        this.start = start;
        this.size = size;
        this.maxSourceSize = maxSourceSize;
        this.chunkBytes = chunkBytes;
        this.expectedDigest = expectedDigest;
        this.digest = expectedDigest == null ? null : Sha256Digests.sha256();
        this.release = Objects.requireNonNull(release);
        remaining = new AtomicLong(size);
    }

    void validate() throws IOException {
        if (totalSize < 0 || totalSize > maxSourceSize || start < 0 || size < 0 || start > totalSize
                || size > totalSize - start || !source.isOpen() || source.position() != start
                || source.size() != totalSize) {
            throw new IllegalArgumentException("FILE upload requires the exact source size and acknowledged offset");
        }
    }

    long size() {
        return size;
    }

    HttpRequest.BodyPublisher publisher() {
        if (!lifetime.isOpen()) throw new IllegalStateException("FILE upload source is closed");
        if (size == 0) return HttpRequest.BodyPublishers.noBody();
        var body = HttpRequest.BodyPublishers.ofByteArrays(() -> {
            if (!subscribed.compareAndSet(false, true) || !lifetime.isOpen()) {
                throw new IllegalStateException("FILE upload cannot reopen an exact source");
            }
            return new UploadChunkIterator();
        });
        return HttpRequest.BodyPublishers.fromPublisher(body, size);
    }

    void bind(CompletableFuture<?> future) {
        lifetime.bind(future);
    }

    void verifyComplete() throws IOException {
        if (!lifetime.isOpen() || remaining.get() != 0 || source.position() != start + size
                || source.size() != totalSize) {
            throw FileWire.invalid();
        }
    }

    String verifyDigest() throws IOException {
        verifyComplete();
        if (digest == null) throw new IllegalStateException("Multipart source commitment required");
        String actual = HexFormat.of().formatHex(digest.digest());
        if (!Sha256Digests.equalSha256(actual, expectedDigest)) {
            throw BoundedHttpExchange.invalidResponse(HttpExchangePurpose.FILE,
                    "Multipart bytes differ from the bound source SHA-256", -1);
        }
        return actual;
    }

    MultipartSourceManifest captureManifest(long partSize) throws IOException {
        int count = MultipartLimits.partCount(totalSize, partSize);
        if (start != 0 || size != totalSize) throw new IllegalStateException("Complete source required for manifest");
        var whole = Sha256Digests.sha256();
        var parts = new ArrayList<String>(count);
        byte[] buffer = new byte[chunkBytes];
        try (var input = new ExactInput()) {
            for (long offset = 0; offset < totalSize;) {
                var part = Sha256Digests.sha256();
                long unread = Math.min(partSize, totalSize - offset);
                offset += unread;
                while (unread > 0) {
                    int copied = input.read(buffer, 0, (int) Math.min(buffer.length, unread));
                    if (copied < 1) throw new IOException("Multipart source ended during manifest capture");
                    whole.update(buffer, 0, copied);
                    part.update(buffer, 0, copied);
                    unread -= copied;
                }
                parts.add(HexFormat.of().formatHex(part.digest()));
            }
        }
        verifyComplete();
        return new MultipartSourceManifest(totalSize, partSize, HexFormat.of().formatHex(whole.digest()), parts);
    }

    @Override
    public void close() throws IOException {
        if (closed.get() || !closing.compareAndSet(false, true)) return;
        try {
            lifetime.close();
            source.close();
            closed.set(true);
            release.accept(this);
        } finally {
            closing.set(false);
        }
    }

    /** Generates chunks on demand; a chunk remains owned by the publisher once returned. */
    private final class UploadChunkIterator implements Iterator<byte[]> {
        private final ExactInput input = new ExactInput();

        @Override
        public boolean hasNext() {
            return remaining.get() != 0;
        }

        @Override
        public byte[] next() {
            if (!hasNext()) throw new NoSuchElementException();
            int length = (int) Math.min(remaining.get(), Math.min(chunkBytes, MAX_WIRE_CHUNK_BYTES));
            var bytes = new byte[length];
            try {
                if (input.readNBytes(bytes, 0, length) != length) {
                    throw new IOException("FILE upload source terminated early");
                }
            } catch (IOException failed) {
                throw new UncheckedIOException(failed);
            }
            return bytes;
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
            if (!lifetime.isOpen()) throw new IOException("FILE upload source is closed");
            long left = remaining.get();
            if (left == 0) return -1;
            int maximum = (int) Math.min(Math.min(length, chunkBytes), left);
            int count = source.read(ByteBuffer.wrap(target, offset, maximum));
            if (count <= 0) throw new IOException("FILE upload source ended before its exact length");
            if (digest != null) digest.update(target, offset, count);
            remaining.addAndGet(-count);
            return count;
        }
    }
}
