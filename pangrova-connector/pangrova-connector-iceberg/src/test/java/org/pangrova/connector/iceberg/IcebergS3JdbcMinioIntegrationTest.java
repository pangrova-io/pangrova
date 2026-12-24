package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.types.enums.PangrovaType;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL catalog and versioned S3-compatible warehouse through the connector factory. */
class IcebergS3JdbcMinioIntegrationTest extends ContainerTestBase {

    private static final String ACCESS_KEY = "iceberg-test";
    private static final String SECRET_KEY = "iceberg-test-secret";
    private static final GenericContainer<?> MINIO = MinioContainer.create()
            .withExposedPorts(9000)
            .withEnv("MINIO_ROOT_USER", ACCESS_KEY)
            .withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .withCommand("server", "/data");

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override
        public String getUser() { return "iceberg-test"; }

        @Override
        public Optional<String> getCatalog() { return Optional.of("iceberg"); }

        @Override
        public Optional<String> getSchema() { return Optional.empty(); }

        @Override
        public Map<String, String> getProperties() { return Map.of(); }
    };

    @BeforeAll
    static void startMinio() {
        isDockerReady();
        MINIO.start();
    }

    @AfterAll
    static void stopMinio() {
        MINIO.stop();
    }

    @Test
    void jdbcWarehousePersistsParquetAndConfinesIndexFileAccessAcrossReopen() throws Exception {
        String endpoint = "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000);
        var postgres = IcebergJdbcTestDatabase.instance();
        String schema = "sdk_s3_" + UUID.randomUUID().toString().replace("-", "");
        String bucket = "iceberg-" + UUID.randomUUID();
        String warehouse = "s3://" + bucket + "/warehouse";
        try (var connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
                var statement = connection.createStatement();
                var objects = S3Client.builder().region(Region.US_EAST_1)
                        .endpointOverride(URI.create(endpoint))
                        .credentialsProvider(StaticCredentialsProvider.create(
                                AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                        .build()) {
            statement.execute("CREATE SCHEMA " + schema);
            try {
                objects.createBucket(request -> request.bucket(bucket));
                objects.putBucketVersioning(request -> request.bucket(bucket).versioningConfiguration(
                        configuration -> configuration.status(BucketVersioningStatus.ENABLED)));
                objects.putObject(request -> request.bucket(bucket).key("warehouse-sibling/sentinel"),
                        RequestBody.fromString("untouched"));
                String jdbc = postgres.getJdbcUrl();
                String jdbcUrl = jdbc + (jdbc.contains("?") ? "&" : "?") + "currentSchema=" + schema;
                Map<String, String> config = Map.ofEntries(
                        Map.entry("type", "jdbc"), Map.entry("uri", jdbcUrl),
                        Map.entry("warehouse", warehouse), Map.entry("jdbc.user", postgres.getUsername()),
                        Map.entry("jdbc.password", postgres.getPassword()), Map.entry("jdbc.schema-version", "V1"),
                        Map.entry("native.storage.s3.endpoint", endpoint),
                        Map.entry("native.storage.s3.region", "us-east-1"),
                        Map.entry("native.storage.s3.path-style-access", "true"),
                        Map.entry("native.storage.s3.tls-enabled", "false"),
                        Map.entry("native.storage.s3.access-key", ACCESS_KEY),
                        Map.entry("native.storage.s3.secret-key", SECRET_KEY));
                String parquetPath = writeWarehouse(config, warehouse, bucket);
                verifyReopenedWarehouse(config, warehouse, bucket, parquetPath, objects);
            } finally {
                statement.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private static String writeWarehouse(Map<String, String> config, String warehouse, String bucket)
            throws Exception {
        var connector = new IcebergConnectorFactory().create("iceberg", config, Optional::empty);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, "data", Map.of());
            metadata.createTable(SESSION, new ConnectorTableMetadata(new SchemaTableName("data", "events"),
                    List.of("id"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                    Map.of()));
            var table = metadata.catalog().loadTable(TableIdentifier.of("data", "events"));
            String parquetPath = table.location() + "/data/events.parquet";
            assertThat(parquetPath).startsWith(warehouse + "/");
            var appender = Parquet.write(table.io().newOutputFile(parquetPath))
                    .schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build();
            try (appender) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("id", 17L);
                appender.add(record);
            }
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(parquetPath)
                    .withFileSizeInBytes(appender.length()).withRecordCount(1)
                    .withMetrics(appender.metrics()).build()).commit();

            var accessor = metadata
                    .getScopedIndexSupport(IcebergIndexTestSessions.scoped("iceberg", "data"))
                    .orElseThrow().getFileSystemAccessor().orElseThrow();
            String index = warehouse + "/index/fixture";
            try (var output = accessor.openOutputStream(index)) {
                output.write("index-bytes".getBytes(StandardCharsets.UTF_8));
            }
            assertThat(accessor.listFiles(warehouse + "/index")).containsExactly(index);
            assertThat(accessor.fileSize(index)).isEqualTo(11);
            String sibling = warehouse + "/index-sibling/fixture";
            try (var output = accessor.openOutputStream(sibling)) {
                output.write(42);
            }
            var prefixIO = (org.apache.iceberg.io.SupportsPrefixOperations) table.io();
            assertThat(prefixIO.listPrefix(warehouse + "/index")).extracting(
                    org.apache.iceberg.io.FileInfo::location).containsExactly(index);
            prefixIO.deletePrefix(warehouse + "/index");
            assertThat(accessor.exists(sibling)).isTrue();
            assertThat(accessor.exists(index)).isFalse();
            try (var output = accessor.openOutputStream(index)) {
                output.write("index-bytes".getBytes(StandardCharsets.UTF_8));
            }
            assertThatThrownBy(() -> accessor.openOutputStream(
                    "s3://" + bucket + "/warehouse-sibling/sentinel"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Storage location is outside its exact scoped warehouse");
            return parquetPath;
        } finally {
            connector.shutdown();
        }
    }

    private static void verifyReopenedWarehouse(Map<String, String> config, String warehouse,
            String bucket, String parquetPath, S3Client objects) throws Exception {
        var reopened = new IcebergConnectorFactory().create("iceberg", config, Optional::empty);
        try {
            var metadata = (IcebergMetadata) reopened.getMetadata(SESSION);
            var table = metadata.catalog().loadTable(TableIdentifier.of("data", "events"));
            assertThat(table.currentSnapshot()).isNotNull();
            var selection = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION,
                    new SchemaTableName("data", "events")));
            var support = metadata
                    .getScopedIndexSupport(IcebergIndexTestSessions.scoped("iceberg", "data")).orElseThrow();
            var files = support.selectedScalarFiles(selection).orElseThrow();
            assertThat(files).hasSize(1).allSatisfy(file -> assertThat(file.path()).isEqualTo(parquetPath));
            try (var reader = support.getColumnValueReader(selection, files).orElseThrow();
                    var rows = reader.readColumns(parquetPath, List.of("id"))) {
                assertThat(rows.next()).containsExactly(17L);
                assertThat(rows.hasNext()).isFalse();
            }
            try (var input = metadata
                    .getScopedIndexSupport(IcebergIndexTestSessions.scoped("iceberg", "data"))
                    .orElseThrow().getFileSystemAccessor().orElseThrow()
                    .openInputStream(warehouse + "/index/fixture")) {
                assertThat(input.readAllBytes()).isEqualTo("index-bytes".getBytes(StandardCharsets.UTF_8));
            }
            var indexHistory = objects.listObjectVersions(request -> request.bucket(bucket)
                    .prefix("warehouse/index/fixture"));
            assertThat(indexHistory.versions()).hasSize(2);
            assertThat(indexHistory.deleteMarkers()).singleElement()
                    .satisfies(marker -> assertThat(marker.key()).isEqualTo("warehouse/index/fixture"));
            String key = URI.create(parquetPath).getPath().substring(1);
            assertThat(objects.listObjectVersions(request -> request.bucket(bucket).prefix(key)).versions())
                    .anySatisfy(version -> {
                        assertThat(version.key()).isEqualTo(key);
                        assertThat(version.versionId()).isNotBlank();
                    });
            assertThat(objects.getObjectAsBytes(request -> request.bucket(bucket)
                    .key("warehouse-sibling/sentinel")).asUtf8String()).isEqualTo("untouched");
        } finally {
            reopened.shutdown();
        }
    }
}
