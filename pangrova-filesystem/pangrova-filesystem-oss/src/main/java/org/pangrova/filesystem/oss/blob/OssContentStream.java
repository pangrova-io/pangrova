package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;

import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.filesystem.api.blob.BlobInputStream;
import org.pangrova.filesystem.api.blob.BlobObjectId;

/** Validates consumed bytes and aborts failures/partial closes without draining a rejected remote body. */
@NotThreadSafe
final class OssContentStream extends InputStream {
    private static final int MAX_READ_BYTES = 64 * 1024;
    private final BlobInputStream body;
    private final BlobObjectId object;
    private final MessageDigest sha256 = OssPublicationDraft.digest("SHA-256");
    private long count;
    private boolean closed;

    OssContentStream(BlobInputStream body, BlobObjectId object) throws IOException {
        this.body = body;
        this.object = object;
        verifyComplete();
    }

    @Override
    public int read() throws IOException {
        requireOpen();
        if (count == object.size()) return -1;
        try {
            int value = body.read();
            if (value == -1) throw new IOException("OSS object body is truncated");
            sha256.update((byte) value);
            count++;
            verifyComplete();
            return value;
        } catch (IOException | RuntimeException | Error failure) {
            abortOnFailure(failure);
            throw failure;
        }
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        requireOpen();
        if (length == 0) return 0;
        if (count == object.size()) return -1;
        int limit = (int) Math.min(object.size() - count, Math.min(length, MAX_READ_BYTES));
        try {
            int read = body.read(buffer, offset, limit);
            if (read == -1) throw new IOException("OSS object body is truncated");
            if (read <= 0 || read > limit) throw new IOException("OSS object body returned an invalid byte count");
            sha256.update(buffer, offset, read);
            count += read;
            verifyComplete();
            return read;
        } catch (IOException | RuntimeException | Error failure) {
            abortOnFailure(failure);
            throw failure;
        }
    }

    private void verifyComplete() throws IOException {
        if (count == object.size() && !HexFormat.of().formatHex(sha256.digest()).equals(object.checksum())) {
            throw new IOException("OSS object body does not match its SHA-256");
        }
    }

    private void abortOnFailure(Throwable failure) {
        closed = true;
        try {
            body.abort();
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    private void requireOpen() throws IOException {
        if (closed) throw new IOException("OSS object stream is closed");
    }

    @Override
    public void close() throws IOException {
        if (closed) return;
        closed = true;
        if (count != object.size()) body.abort();
        else body.close();
    }
}
