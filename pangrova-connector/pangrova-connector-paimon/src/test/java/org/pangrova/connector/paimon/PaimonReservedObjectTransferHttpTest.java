package org.pangrova.connector.paimon;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual physical Paimon writer with its supplied test owner and official OSS V2 transport. */
class PaimonReservedObjectTransferHttpTest {
    private static final String ROOT = "oss://fixture-bucket/root";
    private static final String PATH = "bucket-0/data-immutable.bin";
    private static final String URI = ROOT + "/" + PATH;
    private static final int SIZE = 8 * 1024 * 1024 + 137;
    @TempDir Path directory;

    @Test
    void originalAcknowledgementRemainsSeparateFromBoundedHistoricalVerification() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("paimon-transfer", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var location = ObjectLocation.forRoot("paimon-test", StorageType.OSS, ROOT, wire.endpoint(),
                    "cn-hangzhou", Map.of("access-key-id", "fixture-id", "secret-access-key", "fixture-secret",
                            "session-token", "fixture-token"), Map.of("path-style-access", "true"));
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                    "tenant", UUID.randomUUID(), "main", "db", "events", scope, 0, "a".repeat(64));
            var plan = new PaimonStagedObject.Plan(root, UUID.randomUUID(), 0, "b".repeat(64));
            var ledger = new OriginalOwner();
            var tls = TestHttpsEndpoint.trustContext(ca.root());
            byte[] input = new byte[SIZE + 1];
            Arrays.fill(input, 0, SIZE, (byte) 31);
            input[SIZE] = 92;
            String digest = Sha256Digests.sha256Hex(Arrays.copyOf(input, SIZE));
            PaimonStagedObject slot;
            try (var owner = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(
                    "fixture-id", "fixture-secret", "fixture-token"), tls)) {
                var accessor = owner.accessor(location.profile());
                var writer = new PaimonReservedObjectWriter(plan, ledger, accessor, location);
                slot = writer.reserve(URI, SIZE, digest);
                var borrowed = new ByteArrayInputStream(input);
                writer.submit(slot, borrowed);
                assertThat(borrowed.read()).isEqualTo(92);
                assertThat(ledger.operations).containsExactly("reserve", "start", "acknowledge");
                assertThat(wire.requests().stream().filter(request -> request.method().equals("PUT"))).hasSize(1);
                assertThat(wire.requests()).noneMatch(request -> request.query() != null
                        && request.query().startsWith("versionId="));
                assertThat(wire.historicalObject("/fixture-bucket/root/" + PATH, ledger.original.versionId()))
                        .contains(new OssVersionedObjectFixture.StoredObject(SIZE, digest));
                assertThat(accessor.put(location, PATH, new ByteArrayInputStream(new byte[SIZE]),
                        SIZE, null).immutableVersionId()).isNotEqualTo(ledger.original.versionId());
            }
            wire.clearRequests();
            try (var owner = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(
                    "fixture-id", "fixture-secret", "fixture-token"), tls)) {
                var reopened = new PaimonReservedObjectWriter(plan, ledger,
                        owner.accessor(location.profile()), location);
                assertThat(reopened.verify(slot)).isEqualTo(slot.verified(ledger.original, digest));
            }
            assertThat(ledger.operations).containsExactly("reserve", "start", "acknowledge", "observed", "confirm");
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.method()).isIn("HEAD", "GET");
                assertThat(request.query()).isEqualTo("versionId=" + ledger.original.versionId());
            });
            assertThat(wire.requests().stream().filter(request -> request.method().equals("GET"))
                    .map(OssVersionedObjectFixture.Request::bytes).toList())
                    .containsExactly(8 * 1024 * 1024, 137);
        }
    }

    private static final class OriginalOwner implements PaimonObjectReservationAuthority {
        private final List<String> operations = new ArrayList<>();
        private ExactObjectRevision original;

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes,
                String sha256) {
            operations.add("reserve");
            return new PaimonStagedObject(UUID.randomUUID(), plan, uri, bytes, sha256);
        }

        @Override public void start(PaimonStagedObject slot) {
            operations.add("start");
        }

        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            operations.add("acknowledge");
            slot.requireRevision(revision);
            original = revision;
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            operations.add("observed");
            return original;
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot,
                ExactObjectRevision revision, String digest) {
            operations.add("confirm");
            assertThat(revision).isEqualTo(original);
            return slot.verified(revision, digest);
        }
    }
}
