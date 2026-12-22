package org.pangrova.filesystem.s3.object;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pinned SDK TLS, ordinary original multipart request/ACK and file-backed provider fixture. */
class S3ReservedMultipartTlsTest {
    private static final long FIRST = 8L * 1024 * 1024;
    private static final long TAIL = 37;
    private static final long TOTAL = FIRST + TAIL;
    private static final String OWNER = "123456789012";
    private static final String KMS = "arn:aws:kms:us-east-1:123456789012:key/fixture-key";
    private static final String PATH = "object";
    private static final String UPLOAD = "original-upload";
    private static final String VERSION = "original-version";

    @TempDir Path directory;

    @Test
    void originalMultipartResumesAcrossIndependentClientsAndReadsActualHistoricalBytes() throws Exception {
        try (var fixture = new Fixture(directory)) {
            ReservedMultipartUpload original;
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                assertThat(store.supportsReservedMultipart(fixture.location)).isTrue();
                assertThat(store.requireReservedMultipartTarget(fixture.location, PATH, TOTAL))
                        .isEqualTo(fixture.location.exactTarget(PATH, TOTAL));
                original = store.beginReservedMultipart(fixture.location, PATH, TOTAL, "application/octet-stream");
                assertThat(original.uploadId()).isEqualTo(UPLOAD);
            }
            var restored = new ReservedMultipartUpload(original.target(), original.uploadId());
            UploadedPart first;
            UploadedPart last;
            try (var client = fixture.client(); var data = new PatternInput(FIRST + 1, 4)) {
                first = fixture.store(client).uploadReservedPart(fixture.location, PATH, restored, 1, data, FIRST);
                assertThat(data.read()).isEqualTo(4);
                assertThat(data.closed).isFalse();
                assertThat(data.largestRead).isLessThanOrEqualTo(64 * 1024);
            }
            try (var client = fixture.client(); var data = new PatternInput(TAIL, 7)) {
                last = fixture.store(client).uploadReservedPart(fixture.location, PATH, restored, 2, data, TAIL);
            }
            ExactObjectRevision acknowledgement;
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                var missing = new UploadedPart(first.partNumber(), first.etag(), first.size());
                assertThatThrownBy(() -> store.completeReservedMultipart(fixture.location, PATH, restored,
                        List.of(missing, last))).hasMessageContaining("CRC32");
                acknowledgement = store.completeReservedMultipart(fixture.location, PATH, restored, List.of(last, first));
                assertThat(acknowledgement).isEqualTo(fixture.location.exactRevision(PATH, VERSION, TOTAL));
                assertThat(fixture.protocol.calls()).containsExactly("versioning", "initiate", "part-1", "part-2", "complete");
            }
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                assertThat(store.statReservedRevision(fixture.location, acknowledgement).size()).isEqualTo(TOTAL);
                try (var range = store.openRevisionRange(fixture.location, acknowledgement, FIRST - 2, 5)) {
                    assertThat(range.readAllBytes()).isEqualTo(new byte[]{4, 4, 7, 7, 7});
                }
                try (var range = store.openRevisionRange(fixture.location, acknowledgement, 0, TOTAL)) {
                    var digest = Sha256Digests.sha256();
                    byte[] buffer = new byte[64 * 1024];
                    for (int count; (count = range.read(buffer)) != -1;) digest.update(buffer, 0, count);
                    assertThat(java.util.HexFormat.of().formatHex(digest.digest())).isEqualTo(expectedSha256());
                }
            }
            assertThat(fixture.protocol.calls()).containsExactly("versioning", "initiate", "part-1", "part-2", "complete",
                    "head:" + VERSION, "range:" + VERSION, "range:" + VERSION);
            assertThat(fixture.protocol.negotiated()).containsExactly("CRC32/FULL_OBJECT", "CRC32", "CRC32", "FULL_OBJECT");
            int before = fixture.protocol.calls().size();
            try (var client = fixture.client()) {
                assertThat(ExactObjectRangeTransfer.digestReservedRevision(fixture.store(client), fixture.location,
                        acknowledgement, PATH, TOTAL)).isEqualTo(expectedSha256());
            }
            assertThat(fixture.protocol.calls().subList(before, fixture.protocol.calls().size()))
                    .containsExactly("head:" + VERSION, "range:" + VERSION, "range:" + VERSION);
            assertThat(fixture.protocol.requests().stream().filter(request -> "GET".equals(request.method())
                    && request.rangeBytes() > 0).map(S3VersionedMultipartFixture.Request::rangeBytes).toList())
                    .endsWith(FIRST, TAIL);
            fixture.requireSignedOwner();
        }
    }

    @Test
    void reservedSingleAcknowledgementReadbackUsesOnlyItsOriginalVersion() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            byte[] original = {1, 2, 3, 4};
            var receipt = store.putReservedRevision(fixture.location, PATH, new ByteArrayInputStream(original),
                    original.length, null);
            assertThat(receipt.versionId()).isEqualTo(VERSION);
            int before = fixture.protocol.calls().size();
            assertThat(ExactObjectRangeTransfer.digestReservedRevision(store, fixture.location, receipt, PATH,
                    original.length)).isEqualTo(Sha256Digests.sha256Hex(original));
            assertThat(fixture.protocol.calls().subList(before, fixture.protocol.calls().size()))
                    .containsExactly("head:" + VERSION, "range:" + VERSION);
            fixture.requireSignedOwner();
        }
    }

    @Test
    void originalCompletionReceiptSurvivesIndependentUnavailableEncryptionMetadata() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TAIL, null);
            var part = store.uploadReservedPart(fixture.location, PATH, handle, 1, new PatternInput(TAIL, 7), TAIL);
            var receipt = store.completeReservedMultipart(fixture.location, PATH, handle, List.of(part));
            fixture.protocol.encryptionAvailable(false);
            assertThatThrownBy(() -> store.statReservedRevision(fixture.location, receipt))
                    .hasMessageContaining("encryption policy");
            assertThat(receipt.versionId()).isEqualTo(VERSION);
            fixture.protocol.encryptionAvailable(true);
            assertThat(store.statReservedRevision(fixture.location, receipt).immutableVersionId()).isEqualTo(VERSION);
            assertThat(fixture.protocol.calls()).containsExactly("versioning", "initiate", "part-1", "complete",
                    "head:" + VERSION, "head:" + VERSION);
            fixture.requireSignedOwner();
        }
    }

    @Test
    void absentOriginalVersionIsNotACompletionReceiptAndDoesNotCauseAnotherRequest() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TAIL, null);
            var part = store.uploadReservedPart(fixture.location, PATH, handle, 1, new PatternInput(TAIL, 7), TAIL);
            fixture.protocol.acknowledgeVersion(false);
            assertThatThrownBy(() -> store.completeReservedMultipart(fixture.location, PATH, handle, List.of(part)))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("original version ACK");
            assertThat(fixture.protocol.calls()).containsExactly("versioning", "initiate", "part-1", "complete");
            fixture.requireSignedOwner();
        }
    }

    @Test
    void originalPartRequiresAcknowledgedCrcAndExactManifestAndAbortConfirmsUploadAbsence() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TOTAL, null);
            fixture.protocol.acknowledgeChecksum(false);
            assertThatThrownBy(() -> store.uploadReservedPart(fixture.location, PATH, handle, 1,
                    new PatternInput(FIRST, 4), FIRST)).hasMessageContaining("checksum ACK");
            assertThatThrownBy(() -> store.completeReservedMultipart(fixture.location, PATH, handle,
                    List.of(new UploadedPart(1, "ordinary-fixture", FIRST)))).isInstanceOf(PangrovaException.class);
            store.abortMultipart(handle.resolve(fixture.location, PATH));
            assertThat(fixture.protocol.calls()).containsExactly("versioning", "initiate", "part-1", "abort", "probe");
            assertThat(fixture.protocol.completedObjects()).isZero();
            fixture.requireSignedOwner();
        }
    }

    private static String expectedSha256() {
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[64 * 1024];
        Arrays.fill(buffer, (byte) 4);
        for (long offset = 0; offset < FIRST; offset += buffer.length) digest.update(buffer);
        Arrays.fill(buffer, 0, (int) TAIL, (byte) 7);
        digest.update(buffer, 0, (int) TAIL);
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static final class PatternInput extends InputStream {
        private long remaining;
        private final int value;
        private boolean closed;
        private int largestRead;

        PatternInput(long size, int value) {
            remaining = size;
            this.value = value;
        }

        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return value;
        }

        @Override public int read(byte[] bytes, int offset, int length) {
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            largestRead = Math.max(largestRead, length);
            int count = (int) Math.min(remaining, length);
            Arrays.fill(bytes, offset, offset + count, (byte) value);
            remaining -= count;
            return count;
        }

        @Override public void close() { closed = true; }
    }

    private static final class Fixture implements AutoCloseable {
        private final S3VersionedMultipartFixture protocol;
        private final ObjectLocation location;

        Fixture(Path directory) throws Exception {
            protocol = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
            var profile = new StorageProfile("reserved", StorageType.S3, "bucket", "root",
                    protocol.endpoint(), "us-east-1", Map.of(),
                    Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER,
                            "sse-type", "aws:kms", "sse-kms-key-id", KMS));
            location = new ObjectLocation(profile, "root");
        }

        S3Client client() {
            var profile = location.profile();
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
            var builder = S3ClientRoutes.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(protocol::trustManagers));
            return S3ClientRoutes.openSync(builder, profile);
        }

        S3ObjectStoreAccessor store(S3Client client) {
            return S3ObjectStoreAccessor.forScopedClient(client, location.profile());
        }

        void requireSignedOwner() {
            assertThat(protocol.observedSignedOwner()).isTrue();
        }

        @Override public void close() throws IOException {
            protocol.close();
        }
    }
}
