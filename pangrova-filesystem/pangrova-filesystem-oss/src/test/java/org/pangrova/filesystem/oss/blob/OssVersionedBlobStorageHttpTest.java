package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual OSS SDK over locally trusted TLS, not a real OSS provider test. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssVersionedBlobStorageHttpTest {
    private static final OssBlobStorage.Encryption AES = new OssBlobStorage.Encryption("AES256", "");
    @TempDir static Path directory;
    private OssHttpFixture http;

    @BeforeAll void start() throws Exception { http = new OssHttpFixture(directory); }
    @AfterAll void stop() throws Exception { if (http != null) http.close(); }
    @BeforeEach void reset() {
        http.reset();
        http.versionedMode = true;
        http.versioning = "Enabled";
    }

    @Test
    void publicationReadAndReclaimPreserveIndependentAcknowledgedVersions() throws Exception {
        byte[] bytes = {1, 2, 3};
        BlobObjectId object = object(bytes);
        Path draft = Files.write(directory.resolve("versioned"), bytes);
        try (var storage = storage()) {
            http.putVersion = "version-one";
            var first = storage.publish(object, draft);
            http.putVersion = "version-two";
            var second = storage.publish(object, draft);
            assertThat(first.versionId()).isEqualTo("version-one");
            assertThat(second.versionId()).isEqualTo("version-two");
            assertThat(http.lastPut.authorization()).startsWith("OSS4-HMAC-SHA256 Credential=test-id/");
            try (var input = storage.open(first)) {
                assertThat(input.readAllBytes()).containsExactly(bytes);
            }
            storage.reclaim(first);
            storage.reclaim(first);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.immutableVersions).hasSize(1);
            try (var input = storage.open(second)) {
                assertThat(input.readAllBytes()).containsExactly(bytes);
            }
        }
    }

    @Test
    void absentVersionAndUncertainPublicationNeverAuthorizePathCleanup() throws Exception {
        var object = object(new byte[]{1, 2, 3});
        Path draft = Files.write(directory.resolve("uncertain"), new byte[]{1, 2, 3});
        try (var storage = storage()) {
            http.versioning = "Suspended";
            assertThatThrownBy(() -> storage.publish(object, draft)).isInstanceOf(IOException.class);
            assertThat(http.puts).hasValue(0);
            http.versioning = "Enabled";
            http.putVersion = "null";
            assertThatThrownBy(() -> storage.publish(object, draft)).isInstanceOf(IOException.class);
            assertThat(http.puts).hasValue(1);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void invalidReceiptAndUnverifiedBytesFailBeforeReclaim() throws Exception {
        var object = object(new byte[]{1, 2, 3});
        Path draft = Files.write(directory.resolve("unverified"), new byte[]{1, 2, 3});
        try (var storage = storage()) {
            http.putVersion = "verified-version";
            var receipt = storage.publish(object, draft);
            assertThatThrownBy(() -> new OssVersionedBlobStorage.Receipt(receipt.scope(), object, "null"))
                    .isInstanceOf(IllegalArgumentException.class);
            var scope = receipt.scope();
            var other = new OssVersionedBlobStorage.Scope(scope.endpoint(), scope.region(), scope.bucket(), "other");
            var wrongScope = new OssVersionedBlobStorage.Receipt(other, object, receipt.versionId());
            assertThatThrownBy(() -> storage.reclaim(wrongScope)).isInstanceOf(IllegalArgumentException.class);
            String key = http.immutableVersions.keySet().iterator().next();
            http.immutableVersions.put(key, new OssHttpFixture.Stored(new byte[]{4, 5, 6}, 3,
                    Map.of("sha256", object.checksum(), "size", "3"), "AES256", null, receipt.versionId()));
            assertThatThrownBy(() -> storage.reclaim(receipt)).isInstanceOf(IOException.class);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void ambiguousDeleteAcknowledgementFailsWithoutAdditionalDelete() throws Exception {
        var object = object(new byte[]{1, 2, 3});
        Path draft = Files.write(directory.resolve("ambiguous"), new byte[]{1, 2, 3});
        try (var storage = storage()) {
            http.putVersion = "committed-version";
            var receipt = storage.publish(object, draft);
            http.deleteVersion = "unknown-version";
            assertThatThrownBy(() -> storage.reclaim(receipt))
                    .isInstanceOf(IOException.class).hasMessageContaining("did not acknowledge");
            assertThat(http.deletes).hasValue(1);
            storage.reclaim(receipt);
            assertThat(http.deletes).hasValue(1);
        }
    }

    private OssVersionedBlobStorage storage() throws Exception {
        return new OssVersionedBlobStorage(http.settings(AES),
                new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext());
    }

    private static BlobObjectId object(byte[] bytes) throws Exception {
        return new BlobObjectId("a".repeat(64),
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)), bytes.length);
    }
}
