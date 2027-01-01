package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.ByteArrayInputStream;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageExactObjectBytesTest {
    @Test
    void requiresTheOriginalPhysicalVersionEvenForIdenticalContent() throws Exception {
        byte[] bytes = {1, 2, 3};
        var exact = new StoredReply("original", bytes.length, bytes);
        StageExactObjectBytes.require(exact, "bucket", "key", "original", bytes);
        assertThat(exact.request.bucket()).isEqualTo("bucket");
        assertThat(exact.request.key()).isEqualTo("key");
        assertThat(exact.request.versionId()).isEqualTo("original");
        assertThat(exact.gets).isEqualTo(1);
        assertThat(exact.aborted.get()).isZero();

        var substituted = new StoredReply("other", bytes.length, bytes);
        assertThatThrownBy(() -> StageExactObjectBytes.require(substituted, "bucket", "key", "original", bytes))
                .isInstanceOf(AssertionError.class);
        assertThat(substituted.body.available()).isEqualTo(bytes.length);
        assertThat(substituted.aborted.get()).isOne();
    }

    @Test
    void rejectsWrongLengthAndIncompleteOrTrailingContentWithABoundedRead() {
        byte[] expected = {1, 2, 3};
        var wrongLength = new StoredReply("original", expected.length + 1, expected);
        assertThatThrownBy(() -> StageExactObjectBytes.require(wrongLength, "bucket", "key", "original", expected))
                .isInstanceOf(AssertionError.class);
        assertThat(wrongLength.body.available()).isEqualTo(expected.length);
        assertThat(wrongLength.aborted.get()).isOne();
        var truncated = new StoredReply("original", expected.length, new byte[]{1, 2});
        assertThatThrownBy(() -> StageExactObjectBytes.require(truncated, "bucket", "key", "original", expected))
                .isInstanceOf(AssertionError.class);
        assertThat(truncated.aborted.get()).isOne();
        var overlong = new StoredReply("original", expected.length, new byte[8192]);
        assertThatThrownBy(() -> StageExactObjectBytes.require(overlong, "bucket", "key", "original", expected))
                .isInstanceOf(AssertionError.class);
        assertThat(overlong.body.available()).isEqualTo(8192 - expected.length - 1);
        assertThat(overlong.aborted.get()).isOne();
    }

    private static final class StoredReply implements S3Client {
        private final ByteArrayInputStream body;
        private final AtomicInteger aborted = new AtomicInteger();
        private final ResponseInputStream<GetObjectResponse> reply;
        private GetObjectRequest request;
        private int gets;

        private StoredReply(String version, long declaredLength, byte[] bytes) {
            body = new ByteArrayInputStream(bytes);
            reply = new ResponseInputStream<>(GetObjectResponse.builder().versionId(version).contentLength(declaredLength)
                    .build(), AbortableInputStream.create(body, aborted::incrementAndGet));
        }

        @Override public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest request) {
            gets++;
            this.request = request;
            return reply;
        }

        @Override public String serviceName() { return "s3"; }
        @Override public void close() {}
    }
}
