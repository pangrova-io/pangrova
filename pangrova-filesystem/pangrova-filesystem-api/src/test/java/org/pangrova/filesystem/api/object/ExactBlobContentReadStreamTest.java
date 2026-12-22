package org.pangrova.filesystem.api.object;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactBlobContentReadStreamTest {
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
        var input = ExactObjectReadStream.verifyingSha256(body, () -> {
            aborts.incrementAndGet();
            throw cleanup;
        }, OBJECT.size(), OBJECT.checksum());
        assertThat(input.read()).isEqualTo(CONTENT[0]);
        assertThatThrownBy(() -> {
            if (bulk) input.read(new byte[2]);
            else input.read();
        }).isSameAs(interruption);
        assertThat(interruption.getSuppressed()).containsExactly(cleanup);
        assertThat(aborts).hasValue(1);
        assertThatThrownBy(input::read).isInstanceOf(IOException.class);
        assertThat(reads).hasValue(2);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCause(cleanup);
        assertThat(aborts).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void invalidCountDoesNotEnterTheDigestOrLeaveTheResponseOpen(int count) throws Exception {
        AtomicInteger aborts = new AtomicInteger();
        var body = new ByteArrayInputStream(CONTENT) {
            @Override public int read(byte[] buffer, int offset, int length) { return count; }
        };
        try (var input = ExactObjectReadStream.verifyingSha256(body, aborts::incrementAndGet,
                OBJECT.size(), OBJECT.checksum())) {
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
        try (var input = ExactObjectReadStream.verifyingSha256(body, () -> {
            throw new AssertionError("complete verified response should close normally");
        }, object.size(), object.checksum())) {
            byte[] buffer = new byte[content.length];
            assertThat(input.readNBytes(buffer, 0, buffer.length)).isEqualTo(content.length);
            assertThat(buffer).containsExactly(content);
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(largestRequest).hasValue(64 * 1024);
        assertThat(closes).hasValue(1);
    }

    @Test
    void checksumCompletesOnFinalReadAndCoversSkippedBytes() throws IOException {
        AtomicInteger closes = new AtomicInteger();
        var body = new ByteArrayInputStream(CONTENT) {
            @Override public void close() { closes.incrementAndGet(); }
        };
        try (var input = ExactObjectReadStream.verifyingSha256(body, () -> {
            throw new AssertionError("complete response should close normally");
        }, OBJECT.size(), OBJECT.checksum())) {
            assertThat(input.skip(2)).isEqualTo(2);
            assertThat(input.read()).isEqualTo(CONTENT[2]);
        }
        assertThat(closes).hasValue(1);
    }

    @Test
    void ordinaryChecksumMismatchIsReportedDuringFinalReadNotAfterDelivery() throws IOException {
        AtomicInteger aborts = new AtomicInteger();
        byte[] stored = {1, 2, 4};
        try (var input = ExactObjectReadStream.verifyingSha256(new ByteArrayInputStream(stored),
                aborts::incrementAndGet, OBJECT.size(), OBJECT.checksum())) {
            assertThat(input.readNBytes(2)).containsExactly(1, 2);
            assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessageContaining("SHA-256");
            assertThat(aborts).hasValue(1);
        }
        assertThat(aborts).hasValue(1);
    }

    @Test
    void emptyContentClosesAndPartialContentCancelsWithoutReadingRemainingBytes() throws IOException {
        AtomicInteger closes = new AtomicInteger();
        var empty = new ByteArrayInputStream(new byte[0]) {
            @Override public void close() { closes.incrementAndGet(); }
        };
        try (var input = ExactObjectReadStream.verifyingSha256(empty, () -> {
            throw new AssertionError("empty content should close normally");
        }, 0, Sha256Digests.sha256Hex(new byte[0]))) {
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(closes).hasValue(1);

        AtomicInteger aborts = new AtomicInteger();
        var source = new ByteArrayInputStream(CONTENT);
        try (var input = ExactObjectReadStream.verifyingSha256(source, aborts::incrementAndGet,
                OBJECT.size(), OBJECT.checksum())) {
            assertThat(input.read()).isEqualTo(CONTENT[0]);
        }
        assertThat(aborts).hasValue(1);
        assertThat(source.available()).isEqualTo(2);
    }

    @Test
    void completeSingleAndBulkReadsCloseNormallyWithoutAbort() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        var body = new ByteArrayInputStream(CONTENT) {
            @Override public void close() { closes.incrementAndGet(); }
        };
        try (var input = ExactObjectReadStream.verifyingSha256(body, () -> {
            throw new AssertionError("verified body should close normally");
        }, OBJECT.size(), OBJECT.checksum())) {
            assertThat(input.read()).isEqualTo(CONTENT[0]);
            assertThat(input.readAllBytes()).containsExactly(2, 3);
        }
        assertThat(closes).hasValue(1);
    }
}
