package org.pangrova.connector.iceberg;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.postgresql.ds.PGSimpleDataSource;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual physical Iceberg writer, original PostgreSQL fixture ledger and official OSS V2 transport. */
class IcebergOriginalObjectTransferIntegrationTest {
    private static final String ROOT = "oss://fixture-bucket/root";
    private static final String PATH = "data/immutable.bin";
    private static final String URI = ROOT + "/" + PATH;
    private static final int SIZE = 8 * 1024 * 1024 + 137;
    @TempDir Path directory;

    @Test
    void originalWriterReopensOnlyItsDurableHistoricalVersionThroughSharedFilesystem() throws Exception {
        var database = (PGSimpleDataSource) SharedPostgres.isolatedDataSource();
        try (var ledger = new IcebergReceiptLedgerFixture(database.getURL(), database.getUser(), database.getPassword());
                var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("iceberg-transfer", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var location = ObjectLocation.forRoot("iceberg-test", StorageType.OSS, ROOT, wire.endpoint(),
                    "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var tls = TestHttpsEndpoint.trustContext(ca.root());
            byte[] input = new byte[SIZE + 1];
            Arrays.fill(input, 0, SIZE, (byte) 19);
            input[SIZE] = 91;
            String digest = Sha256Digests.sha256Hex(Arrays.copyOf(input, SIZE));
            CatalogObjectMembership.Receipt receipt;
            try (var owner = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(
                    "fixture-id", "fixture-secret", "fixture-token"), tls)) {
                var accessor = owner.accessor(location.profile());
                var writer = new IcebergReservedObjectWriter("execution", scope,
                        new IcebergExactObjectScope(ROOT, location, owner), location, accessor, ledger);
                var borrowed = new ByteArrayInputStream(input);
                receipt = writer.upload(URI, borrowed, SIZE, digest);
                assertThat(borrowed.read()).isEqualTo(91);
                assertThat(receipt.sha256()).isEqualTo(digest);
                assertThat(wire.historicalObject("/fixture-bucket/root/" + PATH, receipt.version()))
                        .contains(new OssVersionedObjectFixture.StoredObject(SIZE, digest));
                assertThat(ledger.verified("execution", scope)).containsEntry(URI, receipt);
                assertThat(accessor.put(location, PATH, new ByteArrayInputStream(new byte[SIZE]),
                        SIZE, null).immutableVersionId()).isNotEqualTo(receipt.version());
            }
            wire.clearRequests();
            try (var owner = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(
                    "fixture-id", "fixture-secret", "fixture-token"), tls)) {
                var reopened = new IcebergReservedObjectWriter("execution", scope,
                        new IcebergExactObjectScope(ROOT, location, owner), location,
                        owner.accessor(location.profile()), ledger);
                assertThat(reopened.recoverAcknowledged(ledger.slot(URI))).isEqualTo(receipt);
            }
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.method()).isIn("HEAD", "GET");
                assertThat(request.query()).isEqualTo("versionId=" + receipt.version());
            });
            assertThat(wire.requests().stream().filter(request -> request.method().equals("GET"))
                    .map(OssVersionedObjectFixture.Request::bytes).toList())
                    .containsExactly(8 * 1024 * 1024, 137);
        }
    }
}
