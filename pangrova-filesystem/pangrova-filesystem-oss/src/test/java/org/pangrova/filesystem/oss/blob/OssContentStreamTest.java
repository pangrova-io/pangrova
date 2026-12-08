package org.pangrova.filesystem.oss.blob;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobInputStream;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OssContentStreamTest {
    private static final byte[] CONTENT = {1, 2, 3};
    private static final BlobObjectId OBJECT = new BlobObjectId(
            Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(CONTENT), CONTENT.length);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void interruptedBodyIsAbortedBeforeReadReturnsAndCannotResume(boolean bulk) throws Exception {
        IOException interruption = new IOException("transport interrupted");
        IllegalStateException cleanup = new IllegalStateException("abort failed");
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger aborts = new AtomicInteger();
        InputStream body = new InputStream() {
            @Override public int read() throws IOException {
                if (reads.getAndIncrement() == 0) return CONTENT[0];
                throw interruption;
            }
            @Override public void close() { throw new AssertionError("must not drain a failed body"); }
        };
        try (var input = new OssContentStream(new BlobInputStream(body, () -> {
            aborts.incrementAndGet();
            throw cleanup;
        }), OBJECT)) {
            assertThat(input.read()).isEqualTo(CONTENT[0]);
            assertThatThrownBy(() -> {
                if (bulk) input.read(new byte[2]);
                else input.read();
            }).isSameAs(interruption);
            assertThat(interruption.getSuppressed()).containsExactly(cleanup);
            assertThat(aborts).hasValue(1);
            assertThatThrownBy(input::read).isInstanceOf(IOException.class);
            assertThat(reads).hasValue(2);
        }
        assertThat(aborts).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void invalidCountDoesNotEnterTheDigestOrLeaveTheResponseOpen(int count) throws Exception {
        AtomicInteger aborts = new AtomicInteger();
        var body = new ByteArrayInputStream(CONTENT) {
            @Override public int read(byte[] buffer, int offset, int length) { return count; }
        };
        try (var input = new OssContentStream(new BlobInputStream(body, aborts::incrementAndGet), OBJECT)) {
            assertThatThrownBy(() -> input.read(new byte[1])).isInstanceOf(IOException.class)
                    .hasMessageContaining("invalid byte count");
            assertThat(aborts).hasValue(1);
        }
    }

    @Test
    void largeCallerBuffersPreserveDigestAndBoundTheProviderReadWindow() throws IOException {
        byte[] content = new byte[256 * 1024 + 7];
        java.util.Arrays.fill(content, (byte) 42);
        var object = new BlobObjectId(OBJECT.tenantScope(), Sha256Digests.sha256Hex(content), content.length);
        AtomicInteger largestRequest = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        var body = new ByteArrayInputStream(content) {
            @Override public int read(byte[] buffer, int offset, int length) {
                largestRequest.accumulateAndGet(length, Math::max);
                return super.read(buffer, offset, length);
            }
            @Override public void close() { closes.incrementAndGet(); }
        };
        try (var input = new OssContentStream(new BlobInputStream(body, () -> {
            throw new AssertionError("complete verified response should close normally");
        }), object)) {
            byte[] buffer = new byte[content.length];
            assertThat(input.readNBytes(buffer, 0, buffer.length)).isEqualTo(content.length);
            assertThat(buffer).containsExactly(content);
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(largestRequest).hasValue(64 * 1024);
        assertThat(closes).hasValue(1);
    }

    @Test
    void completeSingleAndBulkReadsCloseNormallyWithoutAbort() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        var body = new ByteArrayInputStream(CONTENT) {
            @Override public void close() { closes.incrementAndGet(); }
        };
        try (var input = new OssContentStream(new BlobInputStream(body, () -> {
            throw new AssertionError("verified body should close normally");
        }), OBJECT)) {
            assertThat(input.read()).isEqualTo(CONTENT[0]);
            assertThat(input.readAllBytes()).containsExactly(2, 3);
        }
        assertThat(closes).hasValue(1);
    }
}
