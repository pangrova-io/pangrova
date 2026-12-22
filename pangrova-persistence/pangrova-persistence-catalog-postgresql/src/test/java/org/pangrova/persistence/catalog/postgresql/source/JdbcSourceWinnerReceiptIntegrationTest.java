package org.pangrova.persistence.catalog.postgresql.source;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SourceWinnerReceipt;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.SourceWinnerWireReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.PreparedSourceObject;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Original typed winner data proof only; OSS source publication and cleanup remain unqualified. */
class JdbcSourceWinnerReceiptIntegrationTest {
    private static final String TENANT = "winner-tenant";
    private static final String S3_ROOT = "s3://bucket/warehouse/table.lance";
    private static final String OSS_ROOT = "oss://bucket/warehouse/table.lance";
    private static final String S3_SCOPE = "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c";
    private static final String FINGERPRINT = "a".repeat(64);
    private static final byte[] SCHEMA = HexFormat.of().parseHex("ab".repeat(32));
    private static final byte[] SIDECAR = {10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110};
    private static final String CHECKSUM = Sha256Digests.sha256Hex(SIDECAR);
    private static final String PATH = "_pangrova/staged/transaction-" + CHECKSUM + ".pb";

    @TempDir Path temporary;

    @Test
    void preservesOriginalS3V3InventoryAndStoredRevision() throws Exception {
        exerciseS3(MigratedPostgres.create());
    }

    @Test
    void bindsActualOriginalOssVersionToTheSameDataContractWithoutRegistration() throws Exception {
        exerciseOss(MigratedPostgres.create(), temporary);
    }

    static void exerciseS3(DataSource data) throws Exception {
        var deployment = new SourceCatalogDeployment("winner-s3", "winner-s3-instance", 1);
        var key = new SourceTableKey(TENANT, new SchemaTableName("db", "records"));
        var base = new SourceTableState(key, "table-id", S3_ROOT, 1, 1, 0, 0, SCHEMA, new byte[]{1});
        try (var connection = data.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection, deployment, Map.of("warehouse", "s3://bucket/warehouse",
                    "native.storage.s3.endpoint", "https://localhost:9000", "native.storage.s3.region", "us-east-1",
                    "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true"));
            String scope = JdbcSourceNamespace.exactRevisionScope(connection, deployment, S3_ROOT);
            assertThat(scope).isEqualTo(S3_SCOPE);
            var reservation = new SourcePublicationReservation(base, "winner-execution", FINGERPRINT,
                    "_pangrova/prepared/" + FINGERPRINT + ".manifest", Optional.empty(), scope,
                    SourcePublicationReservation.WINNER_CHECKSUM_V3);
            insertReservation(connection, deployment, reservation);
            var manifest = new SourceObjectPage.ObjectReference(
                    reservation.manifestRelativePath(), 7, SourceObjectPurpose.SOURCE);
            var winner = new SourceObjectPage.ObjectReference(PATH, SIDECAR.length,
                    SourceObjectPurpose.WINNER_SIDECAR, "original-s3-version", CHECKSUM);
            var objects = List.of(manifest, winner);
            var candidate = new AcceptedSourceSnapshot(deployment, TENANT, "table-id", 1, S3_ROOT, 1,
                    reservation.manifestRelativePath(), SCHEMA, SCHEMA, 7, "V2", FINGERPRINT, 1, scope);
            var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
            var header = new PreparedSourcePublication(candidate, 0, objects.size(), page.sha256(), "");
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, page);
            JdbcSourceObjectRegistrar.requireHeader(connection, reservation, header, true);
            assertThat(HexFormat.of().formatHex(page.sha256())).isEqualTo("354c986213919ba87e3ff60876e56bd3e0064915905d8fe8390b84f1a35a2f6f");
            var proof = HexFormat.of().formatHex(JdbcSourceRevisionReceipts.page(reservation, page));
            assertThat(proof).isEqualTo("02a6afaa33c579c72bda235a01deaa7a0f4f6f3aabdf419e007c0782b8e2f447");
            var version = JdbcSourceRevisionReceipts.derive(reservation, winner).orElseThrow();
            assertThat(version.provider()).isEqualTo(StorageType.S3);
            assertThat(version.versionId()).isEqualTo(winner.s3VersionId());
            assertThat(version.objectKey()).isEqualTo("warehouse/table.lance/" + PATH);
            new SourceWinnerReceipt(PATH, version, CHECKSUM).requireOriginal(S3_ROOT, scope);
            try (var statement = connection.prepareStatement("""
                    SELECT exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,
                        exact_revision_version,winner_write_sha256
                    FROM managed_source_objects WHERE fingerprint=? AND relative_path=?
                    """)) {
                statement.setString(1, FINGERPRINT);
                statement.setString(2, PATH);
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("S3");
                    assertThat(rows.getString(2)).isEqualTo(scope);
                    assertThat(rows.getString(3)).isEqualTo(version.objectKey());
                    assertThat(rows.getString(4)).isEqualTo(version.versionId());
                    assertThat(rows.getString(5)).isEqualTo(CHECKSUM);
                }
            }
            connection.commit();
        }
    }

    static void exerciseOss(DataSource data, Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-typed-winner", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var deployment = new SourceCatalogDeployment("winner-oss", "winner-oss-instance", 1);
            ObjectLocation projection;
            try (var connection = data.getConnection()) {
                connection.setAutoCommit(false);
                provision(connection, deployment, Map.of("warehouse", "oss://bucket/warehouse",
                        "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                        "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true"));
                projection = JdbcSourceNamespace.projectManagedRevisionLocation(connection, deployment, TENANT, OSS_ROOT);
                connection.commit();
            }
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS, OSS_ROOT,
                    wire.endpoint(), "cn-hangzhou", Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                    Map.of("path-style-access", "true"));
            assertThat(location.revisionScopeSha256()).isEqualTo(projection.revisionScopeSha256());
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            try (var provider = new OssObjectStoreAccessorProvider(
                    new StaticCredentialsProvider("fixture", "fixture"), trust)) {
                var objects = provider.accessor(location.profile());
                var original = objects.putReservedRevision(location, PATH,
                        new ByteArrayInputStream(SIDECAR), SIDECAR.length, "application/octet-stream");
                assertThat(original.provider()).isEqualTo(StorageType.OSS);
                var receipt = new SourceWinnerReceipt(PATH, original, CHECKSUM);
                receipt.requireOriginal(OSS_ROOT, projection.revisionScopeSha256());
                verifyWire(receipt, projection.revisionScopeSha256());
                assertThat(objects.statReservedRevision(location, original).immutableVersionId())
                        .isEqualTo(original.versionId());
                try (var content = objects.openRevisionRange(location, original, 0, SIDECAR.length)) {
                    assertThat(Sha256Digests.sha256Hex(content.readAllBytes())).isEqualTo(receipt.contentSha256());
                }
                assertThat(wire.historicalObject("/bucket/warehouse/table.lance/" + PATH, original.versionId()))
                        .isPresent();
            }
            verifyNoOssPublication(data, deployment, projection);
        }
    }

    private static void verifyWire(SourceWinnerReceipt original, String scope) throws Exception {
        var header = LanceTransactionReference.newBuilder().setRelativeObjectKey(original.relativePath())
                .setSizeBytes(original.revision().sizeBytes()).setSha256(ProtocolChecksums.sha256(SIDECAR))
                .setTenantId(TENANT).setGeneration("fixture-generation").setWriteId("fixture-write").build();
        var winner = SourceWinnerWireReceipt.encodeOriginal(header, original, OSS_ROOT, scope);
        var member = SourceWinnerWireReceipt.encodePrepared(original, OSS_ROOT, scope);
        assertThat(winner.getS3VersionId()).isEmpty();
        assertThat(member.getS3VersionId()).isEmpty();
        assertThat(winner.hasExactRevision()).isTrue();
        assertThat(member.hasExactRevision()).isTrue();
        var decoded = SourceWinnerWireReceipt.decodePair(
                LanceTransactionReference.parseFrom(winner.toByteArray()),
                PreparedSourceObject.parseFrom(member.toByteArray()), OSS_ROOT, scope);
        assertThat(decoded).isEqualTo(original);
    }

    private static void verifyNoOssPublication(DataSource data, SourceCatalogDeployment deployment,
            ObjectLocation projection) throws Exception {
        try (var connection = data.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcSourceNamespace.projectManagedRevisionLocation(connection, deployment, TENANT, OSS_ROOT))
                    .isEqualTo(projection);
            assertThat(JdbcSourceNamespace.exactRevisionScope(connection, deployment, OSS_ROOT)).isEmpty();
            try (var statement = connection.prepareStatement(
                    "SELECT count(*) FROM managed_source_publications WHERE catalog_name=?")) {
                statement.setString(1, deployment.catalog());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isZero();
                }
            }
            connection.commit();
        }
    }

    private static void provision(Connection connection, SourceCatalogDeployment deployment,
            Map<String, String> properties) throws Exception {
        try (var sql = connection.prepareStatement("""
                INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision,
                    allowed_tenants)
                VALUES(?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,?,?::jsonb)
                """)) {
            sql.setString(1, deployment.catalog());
            sql.setString(2, CanonicalJsonMapper.writeValueAsString(properties));
            sql.setString(3, deployment.incarnation());
            sql.setLong(4, deployment.revision());
            sql.setString(5, "[\"winner-tenant\"]");
            sql.executeUpdate();
        }
    }

    private static void insertReservation(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation) throws Exception {
        try (var sql = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,exact_revision_scope_sha256,exact_receipt_protocol)
                VALUES(?,?,?,?,1,?,'db','records','table-id',?,1,1,0,'PREPARING',?,1,?,
                    'coordinator','process',1,?,3)
                """)) {
            sql.setString(1, reservation.fingerprint());
            sql.setString(2, reservation.executionId());
            sql.setString(3, deployment.catalog());
            sql.setString(4, deployment.incarnation());
            sql.setString(5, TENANT);
            sql.setString(6, S3_ROOT);
            sql.setString(7, reservation.manifestRelativePath());
            sql.setBytes(8, SCHEMA);
            sql.setString(9, reservation.exactRevisionScopeSha256());
            sql.executeUpdate();
        }
    }
}
