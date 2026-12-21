package org.pangrova.filesystem.s3.object;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SDK response fault injection only; real-provider positive cases live in the MinIO suite. */
class S3ObjectRangeProofTest {
    private final ObjectLocation location = new ObjectLocation(new StorageProfile("test", StorageType.S3,
            "bucket", "", "", "us-east-1", Map.of(), Map.of()), "");

    @Test
    void rejectsMissingWrongOrOverflowingByteWindowEvidenceAndAbortsTheBody() throws IOException {
        for (String range : List.of("", "bytes 0-2/10", "bytes 2-4/11", "bytes 2-5/10",
                "bytes 2-4/9999999999999999999999999999")) {
            var client = client();
            var aborted = new AtomicInteger();
            var response = GetObjectResponse.builder().eTag("etag").contentLength(3L)
                    .contentRange(range.isEmpty() ? null : range).build();
            client.reply = new ResponseInputStream<>(response,
                    AbortableInputStream.create(new ByteArrayInputStream(new byte[]{2, 3, 4}),
                            aborted::incrementAndGet));
            assertThatThrownBy(() -> new S3ObjectStoreAccessor(client).openRange(location, "item", 2, 3, null))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte window");
            assertThat(aborted.get()).isEqualTo(1);
        }
    }

    @Test
    void rejectsAnIgnoredRangeEvenWhenTheFullObjectRetainsTheExpectedEtag() {
        var client = client();
        var aborted = new AtomicInteger();
        var response = GetObjectResponse.builder().eTag("etag").contentLength(10L).build();
        client.reply = new ResponseInputStream<>(response,
                AbortableInputStream.create(new ByteArrayInputStream(new byte[10]), aborted::incrementAndGet));
        assertThatThrownBy(() -> new S3ObjectStoreAccessor(client).openRange(location, "item", 2, 3, null))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("byte window");
        assertThat(aborted.get()).isEqualTo(1);
    }

    @Test
    void acceptsTheExactWindowAndPreservesTheConditionalRangeRequest() throws IOException {
        var client = client();
        var response = GetObjectResponse.builder().eTag("etag").contentLength(3L)
                .contentRange("BYTES 0002-0004/0010").build();
        client.reply = new ResponseInputStream<>(response,
                AbortableInputStream.create(new ByteArrayInputStream(new byte[]{2, 3, 4})));
        try (var input = new S3ObjectStoreAccessor(client).openRange(location, "item", 2, 3, null)) {
            assertThat(input.readAllBytes()).containsExactly((byte) 2, (byte) 3, (byte) 4);
        }
        assertThat(client.gets).isEqualTo(1);
        assertThat(client.request.range()).isEqualTo("bytes=2-4");
        assertThat(client.request.ifMatch()).isEqualTo("etag");
    }

    @Test
    void zeroLengthDoesNotIssueAnInvalidGetAndInvalidNegativeLengthsAreRejected() throws IOException {
        var client = client();
        var accessor = new S3ObjectStoreAccessor(client);
        try (var input = accessor.openRange(location, "item", 10, 0, null)) {
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThatThrownBy(() -> accessor.openRange(location, "item", 0, -2, null))
                .isInstanceOf(PangrovaException.class);
        assertThat(client.gets).isZero();
    }

    @Test
    void scopedAccessorRejectsASecondProfileBeforeSigningOrCallingTheSdk() {
        var client = client();
        var scoped = new S3ObjectStoreAccessor(client, null, java.util.Set.of(), () -> client,
                java.util.Set.of(), location.profile());
        var other = new ObjectLocation(new StorageProfile("test", StorageType.S3,
                "other-bucket", "", "", "us-east-1", Map.of(), Map.of()), "");
        var upload = new org.pangrova.filesystem.api.object.MultipartUpload("id", other, "item");
        var data = new ByteArrayInputStream(new byte[] {1});
        var part = new org.pangrova.filesystem.api.object.UploadedPart(1, "etag", 1);
        List<org.assertj.core.api.ThrowableAssert.ThrowingCallable> operations = List.of(
                () -> scoped.head(other, "item"),
                () -> scoped.openRange(other, "item", 0, 0, null),
                () -> scoped.list(other, "", null, 1),
                () -> scoped.presign(other, "item", java.time.Duration.ofSeconds(10), true),
                () -> scoped.put(other, "item", data, 1, "text/plain"),
                () -> scoped.delete(other, "item", null),
                () -> scoped.beginMultipart(other, "item", "text/plain"),
                () -> scoped.uploadPart(upload, 1, data, 1),
                () -> scoped.completeMultipart(upload, List.of(part)),
                () -> scoped.abortMultipart(upload));
        for (var operation : operations) {
            assertThatThrownBy(operation).isInstanceOf(PangrovaException.class).hasMessageContaining("profile");
        }
        assertThat(scoped.supportsExactConditionalCreate(other)).isFalse();
        assertThat(client.heads).isZero();
        assertThat(data.available()).isOne();
        assertThat(scoped.head(location, "item").size()).isEqualTo(10);
        assertThat(client.heads).isOne();
    }

    @Test
    void unversionedReadRequiresTheSameTagOnBothResponses() {
        var client = client();
        var accessor = new S3ObjectStoreAccessor(client);
        client.tag = null;
        assertThatThrownBy(() -> accessor.openRange(location, "item", 2, 3, null))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("ETag");
        assertThat(client.gets).isZero();
        client.tag = "etag";
        var aborted = new AtomicInteger();
        var response = GetObjectResponse.builder().contentLength(3L).contentRange("bytes 2-4/10").build();
        client.reply = new ResponseInputStream<>(response,
                AbortableInputStream.create(new ByteArrayInputStream(new byte[]{2, 3, 4}), aborted::incrementAndGet));
        assertThatThrownBy(() -> accessor.openRange(location, "item", 2, 3, null))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("ETag");
        assertThat(aborted.get()).isOne();
    }

    @Test
    void failedResponseAbortPreservesBothErrors() {
        var client = client();
        var cleanup = new IllegalStateException("release failed");
        var response = GetObjectResponse.builder().eTag("other").contentLength(3L)
                .contentRange("bytes 2-4/10").build();
        client.reply = new ResponseInputStream<>(response, AbortableInputStream.create(
                new ByteArrayInputStream(new byte[]{2, 3, 4}), () -> { throw cleanup; }));
        assertThatThrownBy(() -> new S3ObjectStoreAccessor(client).openRange(location, "item", 2, 3, null))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("ETag")
                .satisfies(error -> assertThat(error.getSuppressed()).containsExactly(cleanup));
    }

    private static FaultClient client() { return new FaultClient(); }

    private static final class FaultClient implements S3Client {
        private ResponseInputStream<GetObjectResponse> reply;
        private GetObjectRequest request;
        private int gets;
        private int heads;
        private String tag = "etag";

        @Override public HeadObjectResponse headObject(HeadObjectRequest ignored) {
            heads++;
            return HeadObjectResponse.builder().contentLength(10L).eTag(tag)
                    .lastModified(java.time.Instant.EPOCH).build();
        }

        @Override public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest supplied) {
            gets++;
            request = supplied;
            return java.util.Objects.requireNonNull(reply, "Unexpected GET in a zero-length test");
        }

        @Override public String serviceName() { return "s3"; }
        @Override public void close() { }
    }
}
