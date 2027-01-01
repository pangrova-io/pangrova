package org.pangrova.shuffle.server;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual OSS SDK and immutable MetaServer batch inventory; does not enable a public OSS Shuffle mode. */
@Tag("integration")
class ReservedShuffleOssPublicationIntegrationTest {
    @TempDir
    Path directory;

    @Test
    void acknowledgedOssObjectCanBeVerifiedAndPublishedWithoutRepeatingItsUpload() throws Exception {
        var scope = new ReservedShuffleFixture("run");
        var metadata = scope.ledger;
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("shuffle-oss", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                });
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("fixture", "fixture"),
                        TestHttpsEndpoint.trustContext(ca.root()))) {
            var profile = new StorageProfile("shuffle", StorageType.OSS, "test-bucket", "shuffle",
                    wire.endpoint(), "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true", "sse-type", "AES256"));
            var location = new ObjectLocation(profile, "shuffle");
            var ledger = new ShuffleObjectPublications(metadata);
            var objects = new ReservedShuffleObjects(ledger, provider.accessor(profile), location);
            String logical = "run/producer-0/attempt-0/data";
            byte[] data = {1, 2, 3};
            var grant = scope.grant();
            String sha = Sha256Digests.sha256Hex(data);
            var readOnly = new ReservedShuffleObjects(ledger,
                    ReadOnlyObjectStoreAccessor.of(provider.accessor(profile)), location);
            assertThatThrownBy(() -> readOnly.reserve(grant, "run", logical, data.length, sha))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> objects.reserve(grant, "run", logical, 5L * 1024 * 1024 * 1024 + 1, sha))
                    .isInstanceOf(PangrovaException.class);
            String sample = "@submissions/tracked/" + new UUID(0, 0) + "/" + grant + "/" + new UUID(0, 0);
            String prefix = "shuffle/" + "a".repeat(1024 - 1 - sample.length() - "shuffle/".length());
            var longLocation = new ObjectLocation(profile, prefix);
            var longObjects = new ReservedShuffleObjects(ledger, provider.accessor(profile), longLocation);
            assertThat(longLocation.exactTarget(sample, data.length).objectKey()).hasSize(1024);
            assertThatThrownBy(() -> longObjects.reserve(grant, "run", logical, data.length, sha))
                    .hasMessageContaining("byte limit");
            assertThat(scope.inventory().submissions.rows.size()).isZero();
            assertThat(scope.inventory().submissions.published.size()).isZero();
            assertThat(wire.requests()).isEmpty();
            var slot = objects.reserve(grant, "run", logical, data.length, sha);
            assertThatThrownBy(() -> readOnly.submit(slot, new ByteArrayInputStream(data)))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(scope.inventory().submissions.rows.size()).isOne();
            assertThat(wire.requests()).isEmpty();
            // Same live original owner, still RESERVED because the local admission failed.
            objects.submit(slot, new ByteArrayInputStream(data));
            var original = ledger.acknowledged(slot).orElseThrow();
            assertThat(ledger.find("run", logical)).isEmpty();
            assertThat(wire.requests()).noneMatch(request -> "HEAD".equals(request.method()));

            var recoveredLedger = new ShuffleObjectPublications(metadata);
            var restored = recoveredLedger.recover("run", slot.reservation(), slot.id());
            var restarted = new ReservedShuffleObjects(recoveredLedger,
                    ReadOnlyObjectStoreAccessor.of(provider.accessor(profile)), location);
            try (var unavailable = wire.withdraw("/" + profile.bucket() + "/" + original.objectKey(),
                    original.versionId())) {
                assertThatThrownBy(() -> restarted.verifyAndPublish(restored)).isInstanceOf(PangrovaException.class);
                assertThat(recoveredLedger.acknowledged(restored)).contains(original);
                assertThat(recoveredLedger.find("run", logical)).isEmpty();
            }
            var winner = restarted.verifyAndPublish(restored);
            assertThat(winner.revision()).isEqualTo(original);
            assertThat(recoveredLedger.find("run", logical)).contains(winner);
            assertThat(wire.requests().stream().filter(request -> "PUT".equals(request.method()))).hasSize(1);
            assertThat(wire.requests().stream().filter(request -> "HEAD".equals(request.method())))
                    .hasSize(2).allSatisfy(request -> assertThat(request.query())
                            .isEqualTo("versionId=" + original.versionId()));
            assertThat(wire.requests().stream().filter(request -> "GET".equals(request.method())
                    && request.query().startsWith("versionId=")))
                    .singleElement().satisfies(request -> assertThat(request.bytes()).isEqualTo(data.length));
        }
    }
}
