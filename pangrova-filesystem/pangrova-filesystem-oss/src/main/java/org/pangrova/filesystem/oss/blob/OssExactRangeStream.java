package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.filesystem.api.blob.BlobInputStream;

/** A range owns its transport until exactly its declared length is consumed. */
@NotThreadSafe
final class OssExactRangeStream extends InputStream {
    private final BlobInputStream body;
    private long remaining;
    private boolean closed;

    OssExactRangeStream(BlobInputStream body, long length) {
        this.body = body;
        remaining = length;
    }

    @Override
    public int read() throws IOException {
        requireOpen();
        if (remaining == 0) return -1;
        try {
            int value = body.read();
            if (value == -1) throw new IOException("OSS range is truncated");
            remaining--;
            return value;
        } catch (IOException | RuntimeException | Error failure) {
            abort(failure);
            throw failure;
        }
    }

    @Override
    public int read(byte[] data, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, data.length);
        requireOpen();
        if (length == 0) return 0;
        if (remaining == 0) return -1;
        try {
            int count = body.read(data, offset, (int) Math.min(length, remaining));
            if (count == -1) throw new IOException("OSS range is truncated");
            remaining -= count;
            return count;
        } catch (IOException | RuntimeException | Error failure) {
            abort(failure);
            throw failure;
        }
    }

    private void abort(Throwable failure) {
        closed = true;
        try {
            body.abort();
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    private void requireOpen() throws IOException {
        if (closed) throw new IOException("OSS range is closed");
    }

    @Override
    public void close() throws IOException {
        if (closed) return;
        closed = true;
        if (remaining == 0) body.close();
        else body.abort();
    }
}
