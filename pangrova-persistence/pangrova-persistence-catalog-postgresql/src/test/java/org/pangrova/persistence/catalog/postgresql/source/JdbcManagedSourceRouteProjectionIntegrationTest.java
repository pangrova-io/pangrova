package org.pangrova.persistence.catalog.postgresql.source;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary locked Catalog route identity and official versioned OSS readback; not publication qualification. */
class JdbcManagedSourceRouteProjectionIntegrationTest {
    private static final String WAREHOUSE = "oss://bucket/warehouse";
    private static final String ROOT = WAREHOUSE + "/records.lance";
    private static final String TENANT = "route-tenant";
    private static final String MEMBER = "data/chunk.lance";
    private static final byte[] CONTENT = {0, 1, 2, 3, 4, 5};

    @TempDir Path temporary;

    @Test
    void projectsExactOwnedManagedOssRouteWithoutEnablingPublication() throws Exception {
        exercise(MigratedPostgres.create(), temporary);
    }

    @Test
    void preservesOriginalS3ProjectionIdentity() throws Exception {
        exerciseS3(MigratedPostgres.create());
    }

    static void exerciseS3(DataSource data) throws Exception {
        var deployment = new SourceCatalogDeployment("managed-s3-route", "s3-route-incarnation", 1);
        String root = "s3://bucket/warehouse/table.lance";
        try (var connection = data.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection, deployment, Map.of("warehouse", "s3://bucket/warehouse",
                    "native.storage.s3.endpoint", "https://localhost:9000", "native.storage.s3.region", "us-east-1",
                    "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true"));
            var projection = JdbcSourceNamespace.projectManagedRevisionLocation(connection, deployment, TENANT, root);
            assertThat(projection.revisionScopeSha256())
                    .isEqualTo("56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c");
            assertThat(JdbcSourceNamespace.exactRevisionScope(connection, deployment, root))
                    .isEqualTo(projection.revisionScopeSha256());
            connection.commit();
        }
    }

    static void exercise(DataSource data, Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-managed-route", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var deployment = new SourceCatalogDeployment("managed-oss-route", "route-incarnation", 1);
            var projection = project(data, deployment, wire.endpoint());
            assertThat(projection.profile().type()).isEqualTo(StorageType.OSS);
            assertThat(projection.profile().name()).isEqualTo(AcceptedSourceSnapshot.REVISION_PROFILE);
            assertThat(projection.profile().credentials()).isEmpty();
            assertThat(projection.baseKey()).isEqualTo("warehouse/records.lance");
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                    ROOT, wire.endpoint(), "cn-hangzhou", Map.of("access-key-id", "fixture",
                            "secret-access-key", "fixture"), Map.of("path-style-access", "true"));
            assertThat(location.revisionScopeSha256()).isEqualTo(projection.revisionScopeSha256());
            var version = writeAndRead(ca, location);
            assertThat(version.revision().provider()).isEqualTo(StorageType.OSS);
            assertThat(version.revision().scopeSha256()).isEqualTo(projection.revisionScopeSha256());
            var scope = new CatalogObjectMembership.Scope(projection.revisionScopeSha256(), ROOT);
            var membership = CatalogObjectMembership.verifyExact(scope, List.of(
                    new CatalogObjectMembership.Required(ROOT + "/" + MEMBER, CONTENT.length)).iterator(),
                    List.of(version).iterator());
            assertThat(membership.objectCount(scope)).isEqualTo(1);
            assertThat(membership.digest(scope)).hasSize(64);
            assertThat(wire.historicalObject("/bucket/warehouse/records.lance/" + MEMBER,
                    version.revision().versionId())).isPresent();
            verifyUnchangedCatalog(data, deployment, projection);
        }
    }

    private static CatalogObjectMembership.ExactReceipt writeAndRead(TestTlsAuthority ca, ObjectLocation location)
            throws Exception {
        var trust = TestHttpsEndpoint.trustContext(ca.root());
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                trust)) {
            var accessor = provider.accessor(location.profile());
            var written = accessor.put(location, MEMBER, new ByteArrayInputStream(CONTENT), CONTENT.length,
                    "application/octet-stream");
            assertThat(written.immutableVersionId()).isNotBlank();
            var original = location.exactRevision(MEMBER, written.immutableVersionId(), written.size());
            assertThat(accessor.statRevision(location, original).immutableVersionId())
                    .isEqualTo(original.versionId());
            try (var body = accessor.openRevisionRange(location, original, 0, CONTENT.length)) {
                assertThat(body.readAllBytes()).containsExactly(CONTENT);
            }
            return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + MEMBER, original,
                    Sha256Digests.sha256Hex(CONTENT));
        }
    }

    private static ObjectLocation project(DataSource data, SourceCatalogDeployment deployment, String endpoint)
            throws Exception {
        try (var connection = data.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection, deployment, Map.of("warehouse", WAREHOUSE,
                    "native.storage.oss.endpoint", endpoint, "native.storage.oss.region", "cn-hangzhou",
                    "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true"));
            var result = JdbcSourceNamespace.projectManagedRevisionLocation(connection, deployment, TENANT, ROOT);
            connection.commit();
            return result;
        }
    }

    private static void provision(Connection connection, SourceCatalogDeployment deployment,
            Map<String, String> properties) throws Exception {
        try (var statement = connection.prepareStatement("""
                INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision,
                    allowed_tenants)
                VALUES(?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,?,?::jsonb)
                """)) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, org.pangrova.common.json.CanonicalJsonMapper.writeValueAsString(properties));
            statement.setString(3, deployment.incarnation());
            statement.setLong(4, deployment.revision());
            statement.setString(5, "[\"route-tenant\"]");
            statement.executeUpdate();
        }
    }

    private static void verifyUnchangedCatalog(DataSource data, SourceCatalogDeployment deployment,
            ObjectLocation projection) throws Exception {
        try (Connection reopened = data.getConnection()) {
            reopened.setAutoCommit(false);
            assertThat(JdbcSourceNamespace.projectManagedRevisionLocation(reopened, deployment, TENANT, ROOT))
                    .isEqualTo(projection);
            assertThat(JdbcSourceNamespace.exactRevisionScope(reopened, deployment, ROOT)).isEmpty();
            try (var statement = reopened.prepareStatement("""
                    SELECT (SELECT count(*) FROM managed_source_heads WHERE catalog_name=?),
                        (SELECT count(*) FROM managed_source_publications WHERE catalog_name=?)
                    """)) {
                statement.setString(1, deployment.catalog());
                statement.setString(2, deployment.catalog());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isZero();
                    assertThat(rows.getLong(2)).isZero();
                }
            }
            reopened.commit();
        }
    }
}
