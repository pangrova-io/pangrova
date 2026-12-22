package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.testkit.MinioContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Normal SQL dispatch, authoritative JDBC snapshot membership and Worker JNI over versioned MinIO. */
class IcebergOriginalVersionSqlE2ETest extends SqlE2ETestBase {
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
                String schema;
                String database;
                try (var connection = db.getConnection()) {
                    schema = connection.getSchema();
                    database = connection.getMetaData().getURL().split("\\?", 2)[0];
                }
                var config = new HashMap<>(Map.of("type", "jdbc", "warehouse", "s3://" + BUCKET + "/warehouse",
                        "native.storage.s3.endpoint", endpoint.toString(), "native.storage.s3.region", "us-east-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "false",
                        "native.storage.s3.access-key", ACCESS, "native.storage.s3.secret-key", SECRET));
                config.putAll(Map.of("uri", database, "jdbc.user", pgUsername(), "jdbc.password", pgPassword(),
                        "jdbc.schema-version", "V1", "jdbc.currentSchema", schema));
                registerTestConnectors(List.of(new ConnectorTestConfig("lake", "db", "iceberg", config)));
                var deployed = testCatalogRegistry().getCatalog("lake").getDescriptor();
                var catalog = deployed.sourceDeclaration();
                var snapshots = IcebergJdbcPublicationIntegrationTest.publishForSql(db, catalog, e2eTenantId(),
                        E2E_USER_PRINCIPAL, () -> new S3ObjectStoreAccessorProvider(credentials), spool);
                String oldQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF " + snapshots.first() + " ORDER BY id";
                String newQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF " + snapshots.second() + " ORDER BY id";
                assertThat(sqlRunner.execute(oldQuery)).extracting(r -> r.getLong("id")).containsExactly(7L);
                assertThatThrownBy(() -> sqlRunner.execute("SELECT file_path FROM lake.db.docs$files FOR VERSION AS OF "
                        + snapshots.first())).hasStackTraceContaining("requires original manifest versions");
                var versions = objects.listObjectVersions(r -> r.bucket(BUCKET)).versions();
                // REWRITE_MANIFESTS is opt-in for managed tables; exercise the connector after policy admission.
                try (var c = db.getConnection(); var policy = c.createStatement()) {
                    assertThat(policy.executeUpdate("""
                            INSERT INTO table_control_maintenance_policy(table_id,enabled_operations)
                            SELECT table_id,'["COMPACT","REWRITE_MANIFESTS"]'::jsonb
                            FROM table_control_name_reservation
                            WHERE catalog_name='lake' AND schema_name='db' AND table_name='docs'
                            """)).isOne();
                }
                var pointer = publishedPointer(db);
                var rows = sqlRunner.execute("CALL lake.compact('db.docs')");
                assertThat(rows).singleElement().satisfies(row -> {
                    assertThat(row.getLong("files_compacted")).isZero();
                    assertThat(row.getLong("files_produced")).isZero();
                    assertThat(row.getLong("bytes_rewritten")).isZero();
                });
                assertThat(publishedPointer(db)).isEqualTo(pointer);
                assertThat(objects.listObjectVersions(r -> r.bucket(BUCKET)).versions()).isEqualTo(versions);
                assertThatThrownBy(() -> sqlRunner.execute("CALL lake.rewrite_manifests('db.docs')"))
                        .hasStackTraceContaining("receipt-backed publication");
                assertThat(publishedPointer(db)).isEqualTo(pointer);
                assertThat(objects.listObjectVersions(r -> r.bucket(BUCKET)).versions()).isEqualTo(versions);
                assertThat(sqlRunner.execute(oldQuery)).extracting(r -> r.getLong("id")).containsExactly(7L);
                var a = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.firstKey())).asByteArray();
                var b = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.secondKey())).asByteArray();
                assertThat(a).hasSameSizeAs(b).isNotEqualTo(b);
                var originals = objects.listObjectsV2(r -> r.bucket(BUCKET)).contents();
                for (var file : originals) {
                    byte[] replacement = file.key().equals(snapshots.firstKey()) ? b
                            : file.key().equals(snapshots.secondKey()) ? a : new byte[Math.toIntExact(file.size())];
                    var old = objects.headObject(r -> r.bucket(BUCKET).key(file.key()));
                    assertThat(replacement.length).isEqualTo(old.contentLength().intValue());
                    var replaced = objects.putObject(r -> r.bucket(BUCKET).key(file.key()),
                            RequestBody.fromBytes(replacement));
                    assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(old.versionId());
                }
                assertThat(objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(snapshots.firstKey())).asByteArray())
                        .containsExactly(b);
                assertThat(sqlRunner.execute(oldQuery)).extracting(r -> r.getLong("id")).containsExactly(7L);
                assertThat(sqlRunner.execute(newQuery)).extracting(r -> r.getLong("id")).containsExactly(7L, 9L);
                assertThat(sqlRunner.execute("SELECT snapshot_id FROM lake.db.docs$snapshots"))
                        .extracting(r -> r.getLong("snapshot_id"))
                        .containsExactlyInAnyOrder(snapshots.first(), snapshots.second());
                assertThat(sqlRunner.execute("SELECT snapshot_id FROM lake.db.docs$refs WHERE name='main'"))
                        .extracting(r -> r.getLong("snapshot_id")).containsExactly(snapshots.second());
            }
        }
    }

    private static String publishedPointer(javax.sql.DataSource source) throws java.sql.SQLException {
        try (var c = source.getConnection(); var read = c.createStatement(); var result = read.executeQuery("""
                SELECT metadata_location FROM iceberg_tables
                WHERE catalog_name='lake' AND table_namespace='db' AND table_name='docs'
                """)) {
            assertThat(result.next()).isTrue();
            return result.getString(1);
        }
    }
}
