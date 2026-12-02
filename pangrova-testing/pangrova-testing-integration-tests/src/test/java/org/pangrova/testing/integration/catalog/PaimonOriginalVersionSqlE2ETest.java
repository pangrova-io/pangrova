package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.integration.e2e.fixture.catalog.TestCatalogRegistrar;
import org.pangrova.testing.testkit.MinioContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Normal SQL dispatch, original SDK Worker receipts, authoritative Paimon snapshot membership and Worker JNI over versioned MinIO. */
class PaimonOriginalVersionSqlE2ETest extends SqlE2ETestBase {
    private static final String BUCKET = "fixture-bucket";
    private static final String ACCESS = "minioadmin";
    private static final String SECRET = "minioadmin";

    @TempDir Path spool;

    @Override protected List<ConnectorTestConfig> connectorConfigs() { return List.of(); }

    @Test
    void readsHistoricalRowsAfterReplacingAllOriginalCatalogObjects() throws Exception {
        try (var minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", ACCESS).withEnv("MINIO_ROOT_PASSWORD", SECRET)
                .withCommand("server", "/data")) {
            minio.start();
            URI endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS, SECRET));
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(credentials).build()) {
                objects.createBucket(r -> r.bucket(BUCKET));
                objects.putBucketVersioning(r -> r.bucket(BUCKET).versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
                var db = metadataDataSource();
                var config = Map.of("metastore", "pangrova", "warehouse", "s3://" + BUCKET + "/warehouse",
                        "native.storage.s3.endpoint", endpoint.toString(), "native.storage.s3.region", "us-east-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "false",
                        "native.storage.s3.access-key", ACCESS, "native.storage.s3.secret-key", SECRET);
                var serving = new ConnectorTestConfig("lake", "db", "paimon", config);
                TestCatalogRegistrar.register(testCatalogRegistry(), serving);
                var deployed = testCatalogRegistry().getCatalog("lake").getDescriptor();
                var catalog = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", deployed.incarnationId(),
                        deployed.revision()), "paimon", deployed.properties(), deployed.allowedTenants());
                var snapshots = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog, e2eTenantId(), spool);
                registerTestConnectors(List.of(serving));
                String oldQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF "
                        + snapshots.get(0).publication().snapshot() + " ORDER BY id";
                String newQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF "
                        + snapshots.get(1).publication().snapshot() + " ORDER BY id";
                assertThat(sqlRunner.execute(oldQuery)).extracting(r -> r.getLong("id")).containsExactly(7L);
                var firstFile = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.get(0).key()));
                String originalVersion = firstFile.response().versionId();
                assertThat(originalVersion).isNotBlank();
                var a = firstFile.asByteArray();
                var b = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.get(1).key())).asByteArray();
                assertThat(a).hasSameSizeAs(b).isNotEqualTo(b);
                var originals = objects.listObjectsV2(r -> r.bucket(BUCKET)).contents();
                for (var file : originals) {
                    byte[] replacement = file.key().equals(snapshots.get(0).key()) ? b
                            : file.key().equals(snapshots.get(1).key()) ? a : new byte[Math.toIntExact(file.size())];
                    var old = objects.headObject(r -> r.bucket(BUCKET).key(file.key()));
                    assertThat(replacement.length).isEqualTo(old.contentLength().intValue());
                    var replaced = objects.putObject(r -> r.bucket(BUCKET).key(file.key()),
                            RequestBody.fromBytes(replacement));
                    assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(old.versionId());
                }
                assertThat(objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.get(0).key())).asByteArray())
                        .containsExactly(b);
                var historicalRows = snapshots.get(0).sdkRows(db);
                var currentRows = snapshots.get(1).sdkRows(db);
                assertThat(historicalRows).containsExactly(7L);
                assertThat(currentRows).containsExactly(7L, 9L);
                assertThat(sqlRunner.execute(oldQuery)).extracting(r -> r.getLong("id"))
                        .containsExactlyElementsOf(historicalRows);
                assertThat(sqlRunner.execute(newQuery)).extracting(r -> r.getLong("id"))
                        .containsExactlyElementsOf(currentRows);
                assertThat(sqlRunner.execute("SELECT id FROM lake.db.docs ORDER BY id"))
                        .extracting(r -> r.getLong("id")).containsExactlyElementsOf(currentRows);
                assertThat(sqlRunner.executeExpectingError("SELECT id FROM lake.db.docs FOR VERSION AS OF 999")
                        .message()).contains("No exact accepted Paimon snapshot");
                var deleted = objects.deleteObject(r -> r.bucket(BUCKET).key(snapshots.get(0).key())
                        .versionId(originalVersion));
                assertThat(deleted.versionId()).isEqualTo(originalVersion);
                assertThat(objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.get(0).key())).asByteArray())
                        .containsExactly(b);
                assertThat(sqlRunner.executeExpectingError(oldQuery).errorType()).isEqualTo("RUNTIME");
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    try (var c = db.getConnection(); var sql = c.prepareStatement(
                            "SELECT count(*),count(revoked_at) FROM paimon_retained_publication_owners WHERE tenant_id=?"
                                    + " AND owner_id NOT LIKE '%:sql-sdk-comparison'")) {
                        sql.setString(1, e2eTenantId());
                        try (var rows = sql.executeQuery()) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getLong(1)).isGreaterThanOrEqualTo(5L).isEqualTo(rows.getLong(2));
                        }
                    }
                });
            }
        }
    }
}
