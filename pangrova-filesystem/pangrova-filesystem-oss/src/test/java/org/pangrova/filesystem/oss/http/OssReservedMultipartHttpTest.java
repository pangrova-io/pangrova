package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original upload/part/complete receipts from actual pinned OSS SDK over verified loopback TLS. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssReservedMultipartHttpTest {
    private static final long PART = 8L * 1024 * 1024;
    private static final long TAIL = 137;
    private static final String PATH = "reservation";
    @TempDir static Path directory;
    private OssHttpFixture http;

    @BeforeAll void start() throws Exception { http = new OssHttpFixture(directory); }
    @AfterAll void stop() throws Exception { if (http != null) http.close(); }

    @BeforeEach void reset() {
        http.reset();
        http.versionedMode = true;
        http.filePlaneMode = true;
        http.versioning = "Enabled";
    }

    @Test
    void ordinaryMultipartResumesAcrossProviderInstancesAndReturnsExactCompletedStat() throws Exception {
        var location = location(Map.of("path-style-access", "true"));
        String path = "ordinary/large-object.bin";
        MultipartUpload upload;
        UploadedPart firstPart;
        try (var first = provider()) {
            var accessor = first.accessor(location.profile());
            upload = accessor.beginMultipart(location, path, "application/octet-stream");
            var input = new RepeatedInput(PART + 1, (byte) 23);
            firstPart = accessor.uploadPart(upload, 1, input, PART);
            assertThat(input.remaining).isOne();
            assertThat(input.closed).isFalse();
            assertThat(input.largestRequest).isPositive().isLessThanOrEqualTo(64 * 1024);
            input.close();
        }

        String originalVersion = "ordinary-completion-version";
        String version;
        try (var second = provider()) {
            var accessor = second.accessor(location.profile());
            var restored = new MultipartUpload(upload.uploadId(), location, path);
            var input = new RepeatedInput(TAIL + 1, (byte) 43);
            var finalPart = accessor.uploadPart(restored, 2, input, TAIL);
            assertThat(input.remaining).isOne();
            assertThat(input.closed).isFalse();
            assertThat(input.largestRequest).isPositive().isLessThanOrEqualTo(64 * 1024);
            input.close();
            http.putVersion = originalVersion;
            var completed = accessor.completeMultipart(restored, List.of(finalPart, firstPart));
            assertThat(completed.path()).isEqualTo(path);
            assertThat(completed.size()).isEqualTo(PART + TAIL);
            assertThat(completed.immutableVersionId()).isEqualTo(originalVersion);
            assertThat(http.heads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo(originalVersion);
            assertThat(http.multipartInitiations).hasValue(1);
            assertThat(http.multipartParts).hasValue(2);
            assertThat(http.multipartCompletions).hasValue(1);
            assertThat(http.lastCompletedUpload).isEqualTo(upload.uploadId());
            version = completed.providerVersion();
        }

        try (var reader = provider()) {
            var accessor = reader.accessor(location.profile());
            var expected = Sha256Digests.sha256();
            byte[] buffer = new byte[512 * 1024];
            try (var first = new RepeatedInput(PART, (byte) 23); var tail = new RepeatedInput(TAIL, (byte) 43)) {
                transferDigest(first, expected, buffer, PART);
                transferDigest(tail, expected, buffer, TAIL);
            }
            var observed = Sha256Digests.sha256();
            long total = 0;
            try (var input = accessor.openRange(location, path, 0, -1, version)) {
                for (int count; (count = input.read(buffer)) != -1;) {
                    assertThat(count).isPositive().isLessThanOrEqualTo(64 * 1024);
                    observed.update(buffer, 0, count);
                    total += count;
                }
            }
            assertThat(total).isEqualTo(PART + TAIL);
            assertThat(observed.digest()).isEqualTo(expected.digest());
            assertThat(http.gets).hasValue(1);
            assertThat(http.lastExactGetVersion).isEqualTo(originalVersion);
        }
    }

    @Test
    void originalUploadResumesAcrossProviderInstancesAndCompletesBeforeAnyReadback() throws Exception {
        var location = location(Map.of("path-style-access", "true"));
        Path saved = directory.resolve("original-multipart-receipts");
        try (var first = provider()) {
            var accessor = first.accessor(location.profile());
            assertThat(accessor.supportsReservedMultipart(location)).isTrue();
            var upload = accessor.beginReservedMultipart(location, PATH, PART + TAIL, "application/octet-stream");
            assertThat(upload.target()).isEqualTo(location.exactTarget(PATH, PART + TAIL));
            var firstInput = new RepeatedInput(PART + 1, (byte) 23);
            var originalPart = accessor.uploadReservedPart(location, PATH, upload, 1, firstInput, PART);
            assertThat(firstInput.remaining).isEqualTo(1);
            assertThat(firstInput.closed).isFalse();
            save(saved, upload, originalPart);
        }

        var resumed = restore(saved);
        ExactObjectRevision original;
        try (var second = provider()) {
            var accessor = second.accessor(location.profile());
            var secondInput = new RepeatedInput(TAIL + 1, (byte) 43);
            var lastPart = accessor.uploadReservedPart(location, PATH, resumed.upload(), 2, secondInput, TAIL);
            assertThat(secondInput.remaining).isEqualTo(1);
            assertThat(secondInput.closed).isFalse();
            http.putVersion = "original-completion-version";
            original = accessor.completeReservedMultipart(location, PATH, resumed.upload(),
                    List.of(lastPart, resumed.part()));
            assertThat(original).isEqualTo(location.exactRevision(PATH, "original-completion-version", PART + TAIL));
            assertThat(http.multipartInitiations).hasValue(1);
            assertThat(http.multipartParts).hasValue(2);
            assertThat(http.multipartCompletions).hasValue(1);
            assertThat(http.lastCompletedUpload).isEqualTo(resumed.upload().uploadId());
            assertThat(http.lastCompletionBody).contains("<PartNumber>1</PartNumber>", "<PartNumber>2</PartNumber>");
            assertThat(http.lastCompletionBody.indexOf("<PartNumber>1</PartNumber>"))
                    .isLessThan(http.lastCompletionBody.indexOf("<PartNumber>2</PartNumber>"));
            assertThat(http.lastCompletionBody).contains(resumed.part().etag(), lastPart.etag());
            assertThat(http.heads).hasValue(0);
            assertThat(http.gets).hasValue(0);
        }

        // A separate ordinary versioned write in this throwaway fixture proves historical readback.
        try (var reader = provider()) {
            var accessor = reader.accessor(location.profile());
            http.putVersion = "later-ordinary-version";
            var current = accessor.put(location, PATH, new ByteArrayInputStream(new byte[]{99}), 1, null);
            assertThat(current.immutableVersionId()).isEqualTo("later-ordinary-version");
            assertThat(accessor.statReservedRevision(location, original).immutableVersionId())
                    .isEqualTo(original.versionId());
            assertThat(http.lastHeadVersion).isEqualTo(original.versionId());
            var actual = Sha256Digests.sha256();
            var buffer = new byte[64 * 1024];
            for (long offset = 0; offset < original.sizeBytes();) {
                long count = Math.min(1024L * 1024, original.sizeBytes() - offset);
                try (var input = accessor.openRevisionRange(location, original, offset, count)) {
                    transferDigest(input, actual, buffer, count);
                }
                offset += count;
            }
            var expected = Sha256Digests.sha256();
            try (var first = new RepeatedInput(PART, (byte) 23); var second = new RepeatedInput(TAIL, (byte) 43)) {
                transferDigest(first, expected, buffer, PART);
                transferDigest(second, expected, buffer, TAIL);
            }
            byte[] expectedDigest = expected.digest();
            assertThat(actual.digest()).isEqualTo(expectedDigest);
            assertThat(http.gets).hasValue(9);
            int heads = http.heads.get();
            int gets = http.gets.get();
            assertThat(ExactObjectRangeTransfer.digestReservedRevision(accessor, location, original, PATH,
                    original.sizeBytes())).isEqualTo(java.util.HexFormat.of().formatHex(expectedDigest));
            assertThat(http.heads).hasValue(heads + 1);
            assertThat(http.lastHeadVersion).isEqualTo(original.versionId());
            assertThat(http.gets).hasValue(gets + 2);
            assertThat(http.multipartInitiations).hasValue(1);
            assertThat(http.multipartCompletions).hasValue(1);
        }
    }

    @Test
    void multipartTargetValidationHasNoProviderIoAndUsesTheExactOssLimit() throws Exception {
        var location = location(Map.of("path-style-access", "true"));
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            long size = 100L * 1024 * 1024 * 1024;
            assertThat(accessor.requireReservedMultipartTarget(location, "a".repeat(1017), size))
                    .isEqualTo(location.exactTarget("a".repeat(1017), size));
            assertThatThrownBy(() -> accessor.requireReservedMultipartTarget(location, "a".repeat(1018), size))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte limit");
            assertThatThrownBy(() -> accessor.requireReservedMultipartTarget(location, PATH, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(http.versions).hasValue(0);
            assertThat(http.multipartInitiations).hasValue(0);
            assertThat(http.gets).hasValue(0);
            assertThat(http.heads).hasValue(0);
        }
    }

    @Test
    void missingCompletionVersionOrLostResponseRemainsUnacknowledgedWithoutReplay() throws Exception {
        assertUnacknowledgedCompletion(false);
        http.reset();
        http.versionedMode = true;
        http.filePlaneMode = true;
        http.versioning = "Enabled";
        assertUnacknowledgedCompletion(true);
    }

    private void assertUnacknowledgedCompletion(boolean loseResponse) throws Exception {
        var location = location(Map.of("path-style-access", "true"));
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginReservedMultipart(location, PATH, TAIL, null);
            var part = accessor.uploadReservedPart(location, PATH, upload, 1, new RepeatedInput(TAIL, (byte) 7), TAIL);
            http.putVersion = "stored-but-not-acknowledged";
            http.omitMultipartCompletionVersion = !loseResponse;
            http.loseMultipartCompletionResponse = loseResponse;
            assertThatThrownBy(() -> accessor.completeReservedMultipart(location, PATH, upload, List.of(part)))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.multipartCompletions).hasValue(1);
            assertThat(http.multipartInitiations).hasValue(1);
            assertThat(http.heads).hasValue(0);
            assertThat(http.gets).hasValue(0);
            assertThat(http.multipart).doesNotContainKey(upload.uploadId());
            // Server completion and a vanished upload do not produce an original accepted receipt.
            assertThat(http.immutableVersions).containsKey("/test-bucket/files/reservation#stored-but-not-acknowledged");
        }
    }

    @Test
    void originalKmsAcknowledgementPrecedesSeparateExactConfiguredEncryptionVerification() throws Exception {
        var location = location(Map.of("path-style-access", "true", "sse-type", "KMS",
                "sse-kms-key-id", "exact-key"));
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginReservedMultipart(location, PATH, TAIL, null);
            var part = accessor.uploadReservedPart(location, PATH, upload, 1, new RepeatedInput(TAIL, (byte) 17), TAIL);
            http.putVersion = "kms-original";
            var authored = accessor.completeReservedMultipart(location, PATH, upload, List.of(part));
            assertThat(authored.versionId()).isEqualTo("kms-original");
            assertThat(http.heads).hasValue(0);
            assertThat(accessor.statReservedRevision(location, authored).size()).isEqualTo(TAIL);
            assertThat(http.heads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo(authored.versionId());
        }
    }

    private static void transferDigest(InputStream input, MessageDigest digest, byte[] buffer, long count)
            throws java.io.IOException {
        long remaining = count;
        while (remaining > 0) {
            int read = input.read(buffer, 0, (int) Math.min(remaining, buffer.length));
            if (read <= 0) throw new java.io.IOException("Historical multipart range ended early");
            digest.update(buffer, 0, read);
            remaining -= read;
        }
        assertThat(input.read()).isEqualTo(-1);
    }

    private static void save(Path path, ReservedMultipartUpload upload, UploadedPart part) throws Exception {
        try (var out = new DataOutputStream(Files.newOutputStream(path))) {
            out.writeUTF(upload.target().provider().name());
            out.writeUTF(upload.target().scopeSha256());
            out.writeUTF(upload.target().objectKey());
            out.writeLong(upload.target().sizeBytes());
            out.writeUTF(upload.uploadId());
            out.writeInt(part.partNumber());
            out.writeUTF(part.etag());
            out.writeLong(part.size());
        }
    }

    private static Resume restore(Path path) throws Exception {
        try (var in = new DataInputStream(Files.newInputStream(path))) {
            var target = new ExactObjectRevision.Target(StorageType.valueOf(in.readUTF()), in.readUTF(),
                    in.readUTF(), in.readLong());
            var upload = new ReservedMultipartUpload(target, in.readUTF());
            var part = new UploadedPart(in.readInt(), in.readUTF(), in.readLong());
            assertThat(in.read()).isEqualTo(-1);
            return new Resume(upload, part);
        }
    }

    private record Resume(ReservedMultipartUpload upload, UploadedPart part) {}

    private static final class RepeatedInput extends InputStream {
        private long remaining;
        private final byte value;
        private boolean closed;
        private int largestRequest;

        private RepeatedInput(long remaining, byte value) {
            this.remaining = remaining;
            this.value = value;
        }

        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return value & 0xff;
        }

        @Override public int read(byte[] buffer, int offset, int length) {
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            largestRequest = Math.max(largestRequest, length);
            int count = (int) Math.min(remaining, length);
            Arrays.fill(buffer, offset, offset + count, value);
            remaining -= count;
            return count;
        }

        @Override public void close() { closed = true; }
    }

    private ObjectLocation location(Map<String, String> options) {
        var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files", http.endpoint.toString(),
                "cn-hangzhou", Map.of(), options);
        return new ObjectLocation(profile, "files");
    }

    private OssObjectStoreAccessorProvider provider() throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                http.trustContext());
    }
}
