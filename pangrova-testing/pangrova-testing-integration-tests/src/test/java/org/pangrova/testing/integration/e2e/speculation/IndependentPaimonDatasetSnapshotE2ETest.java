package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.testing.integration.catalog.DatasetProducerConsistencyFixture;
import com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.FilesTable;
import org.apache.paimon.table.system.PartitionsTable;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.integration.catalog.PaimonIssuedWorkerIntegrationTest;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Public Paimon Dataset ownership and historical Flight rows from separately packaged roles. */
@E2ETest
class IndependentPaimonDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.paimon_dataset";
    private static final String VERSIONS = "/v1/training-datasets/spec_catalog/default/paimon_dataset/versions/";
    private static final String API = VERSIONS + "1";
    private static final String SOURCE = "lake.db.docs";
    private static final String ICEBERG_SOURCE = "spec_catalog.default.paimon_dataset_labels";
    private static final String LANCE_SOURCE = "dataset_lance.default.reference_source";
    // The real idle retention poll runs every 60s. Allow one whole poll plus 30s
    // of scheduling/metadata slack, and reserve a further 30s for observing the
    // first retirement while the second version is guaranteed not to have expired.
    private static final Duration RETIREMENT_POLL_TOLERANCE = Duration.ofSeconds(90);
    private static final Duration SURVIVING_OWNER_OBSERVATION = Duration.ofSeconds(30);

    @TempDir Path drafts;

    @Test
    @Tag("native-runtime-owner")
    void qualifiedS3SnapshotHistoryMatchesOriginalSdkReceiptsAcrossPackagedProcesses() throws Exception {
        try (var minio = minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                declarePaimonCatalog(processes, endpoint);
                processes.startSecondWorker();
                var db = processes.metadataDataSource();
                var catalog = new PostgresCatalogDeploymentRepository(db)
                        .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
                var published = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var expected = published.stream().map(original -> {
                    var snapshot = original.acceptedSdkSnapshot(db);
                    return new HistoryRow(snapshot.id(), snapshot.schemaId(), snapshot.commitKind().name(),
                            snapshot.totalRecordCount());
                }).toList();
                var table = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
                var boundary = new JdbcPaimonServingCatalog(db, catalog.deployment())
                        .select(table, java.util.OptionalLong.empty()).orElseThrow();
                assertThatThrownBy(() -> historyRows(processes, "SELECT snapshot_id FROM " + SOURCE + "$snapshots"))
                        .isInstanceOf(java.sql.SQLException.class);

                // Isolated test signing only; this fixture never creates production acceptance.
                var report = Files.writeString(drafts.resolve("paimon-history-sdk.txt"), expected.toString());
                processes.restartWithPaimonSnapshotHistory(boundary, report);

                var rows = historyRows(processes, "SELECT snapshot_id, schema_id, commit_kind, total_record_count"
                        + " FROM " + SOURCE + "$snapshots");
                assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(historyRows(processes, "SHOW SNAPSHOTS FROM " + SOURCE))
                        .containsExactlyInAnyOrderElementsOf(expected);
                assertThat(processes.query("SHOW SNAPSHOTS FROM " + SOURCE, FLIGHT).output())
                        .contains("snapshot_id", "total_record_count");
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon history process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    @Tag("native-runtime-owner")
    void independentlySignedManifestRelationsReopenOriginalS3VersionsThroughJdbcAndFlight() throws Exception {
        try (var minio = minioFixture();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                declarePaimonCatalog(processes, endpoint);
                processes.startSecondWorker();
                var db = processes.metadataDataSource();
                var catalog = new PostgresCatalogDeploymentRepository(db)
                        .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
                var issued = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var table = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
                var host = new JdbcPaimonServingCatalog(db, catalog.deployment());
                var selected = host.select(table, java.util.OptionalLong.empty()).orElseThrow();
                var old = sdkManifest(db, host, objects, issued.get(0));
                var current = sdkManifest(db, host, objects, issued.get(1));
                assertThat(old.files()).hasSize(1);
                assertThat(current.files()).hasSize(2);
                assertThat(current.partitions()).isNotEmpty();
                assertThat(current.files()).extracting(ManifestRow::name)
                        .containsExactlyInAnyOrderElementsOf(issued.stream()
                                .map(item -> Path.of(item.key()).getFileName().toString()).toList());
                // Replace only the current object version in this disposable bucket. Reading by key must now fail.
                var replacement = objects.putObject(r -> r.bucket("fixture-bucket").key(old.manifestKey()),
                        software.amazon.awssdk.core.sync.RequestBody.fromString("wrong manifest version"));
                assertThat(replacement.versionId()).isNotBlank().isNotEqualTo(old.manifestVersion());
                verifyManifestRelations(processes, selected, drafts, issued.get(0).publication().snapshot(),
                        old, current);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon manifest process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    static void verifyManifestRelations(IndependentLocalProcesses processes, PaimonServingCatalog.Selected selected,
            Path reports, long previous, Oracle old, Oracle current) throws Exception {
        for (var kind : List.of(MetadataTableKind.FILES, MetadataTableKind.PARTITIONS)) {
            String relation = SOURCE + "$" + kind.suffix();
            boolean files = kind == MetadataTableKind.FILES;
            assertThatThrownBy(() -> manifestRows(processes, "SELECT * FROM " + relation, files))
                    .isInstanceOf(java.sql.SQLException.class);
            Path report = Files.writeString(reports.resolve("sdk-" + kind.suffix() + ".txt"),
                    selected.publication().fingerprint() + " " + old + " " + current);
            processes.restartWithPaimonMetadata(selected, kind, report);
            var expected = files ? current.files() : current.partitions();
            assertThat(manifestRows(processes, "SELECT * FROM " + relation, files))
                    .containsExactlyInAnyOrderElementsOf(expected);
            assertThat(manifestRows(processes, "SELECT * FROM " + relation + " FOR VERSION AS OF "
                    + previous, files))
                    .containsExactlyInAnyOrderElementsOf(files ? old.files() : old.partitions());
            String show = "SHOW " + kind.name() + " FROM " + SOURCE;
            assertThat(manifestRows(processes, show, files)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(processes.query(show, FLIGHT).output()).contains("record_count", "file_size_in_bytes");
        }
    }

    record ManifestRow(String name, long records, long bytes, long files, Long deleted) {}

    record Oracle(List<ManifestRow> files, List<ManifestRow> partitions, String manifestKey,
            String manifestVersion) {
        static Oracle capture(FileStoreTable source, String key, String version) throws Exception {
            return new Oracle(sdkRows(new FilesTable(source), true), sdkRows(new PartitionsTable(source), false),
                    key, version);
        }
    }

    private static List<ManifestRow> manifestRows(IndependentLocalProcesses processes, String sql, boolean files)
            throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(sql)) {
            var result = new ArrayList<ManifestRow>();
            while (rows.next()) {
                String name = files ? Path.of(URI.create(rows.getString("file_path")).getPath()).getFileName().toString()
                        : rows.getString("partition");
                Long deleted = files ? null : rows.getLong("deleted_record_count");
                if (!files && rows.wasNull()) deleted = null;
                result.add(new ManifestRow(name, rows.getLong("record_count"), rows.getLong("file_size_in_bytes"),
                        files ? 1L : rows.getLong("file_count"), deleted));
            }
            return List.copyOf(result);
        }
    }

    // Only acknowledged metadata objects enter the standalone SDK catalog. No serving split or SQL result is reused.
    private Oracle sdkManifest(DataSource db, JdbcPaimonServingCatalog host, S3Client objects,
            PaimonIssuedWorkerIntegrationTest.Published published) throws Exception {
        var publication = published.publication();
        var snapshot = published.acceptedSdkSnapshot(db);
        var owner = new SnapshotPinOwner(java.util.UUID.randomUUID().toString(), 0, "manifest-sdk-oracle");
        var warehouse = Files.createTempDirectory(drafts, "metadata-");
        var table = warehouse.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        String manifestKey = null;
        String manifestVersion = null;
        host.pin(publication, owner);
        try {
            var receipts = host.members(publication, owner, 0, 256);
            assertThat(receipts).hasSize(Math.toIntExact(publication.memberCount()));
            for (var item : receipts) {
                assertThat(item.uri()).startsWith(prefix);
                String relative = item.uri().substring(prefix.length());
                if (!relative.startsWith("schema/") && !relative.startsWith("manifest/")) continue;
                Path file = table.resolve(relative).normalize();
                assertThat(file.startsWith(table)).isTrue();
                String key = URI.create(item.uri()).getRawPath().substring(1);
                byte[] data = objects.getObjectAsBytes(r -> r.bucket("fixture-bucket").key(key)
                        .versionId(item.version())).asByteArray();
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(data)).isEqualTo(item.sha256());
                Files.createDirectories(file.getParent());
                Files.write(file, data);
                if (relative.startsWith("manifest/manifest-") && !relative.startsWith("manifest/manifest-list-")) {
                    manifestKey = key;
                    manifestVersion = item.version();
                }
            }
            host.validate(publication, owner);
        } finally {
            host.revoke(publication, owner);
        }
        assertThat(manifestKey).isNotNull();
        Files.createDirectories(table.resolve("snapshot"));
        Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()),
                org.apache.paimon.utils.JsonSerdeUtil.toJson(snapshot));
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var source = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(source.latestSnapshot().orElseThrow().id()).isEqualTo(snapshot.id());
            return Oracle.capture(source, manifestKey, manifestVersion);
        }
    }

    private static List<ManifestRow> sdkRows(org.apache.paimon.table.Table source, boolean files) throws Exception {
        var converter = new RowDataToObjectArrayConverter(source.rowType());
        var columns = source.rowType().getFieldNames();
        var builder = source.newReadBuilder();
        var result = new ArrayList<ManifestRow>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var original = rows.next();
                String label = original.getString(columns.indexOf(files ? "file_path" : "partition")).toString();
                String name = files ? Path.of(label).getFileName().toString() : label;
                var row = converter.convert(original);
                result.add(new ManifestRow(name, (Long) row[columns.indexOf("record_count")],
                        (Long) row[columns.indexOf("file_size_in_bytes")],
                        files ? 1L : ((Number) row[columns.indexOf("file_count")]).longValue(),
                        files ? null : (Long) row[columns.indexOf("deleted_record_count")]));
            }
        }
        return List.copyOf(result);
    }

    private record HistoryRow(long id, long schema, String kind, Long records) {}

    private static List<HistoryRow> historyRows(IndependentLocalProcesses processes, String statement)
            throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(statement)) {
            var result = new ArrayList<HistoryRow>();
            while (rows.next()) {
                long count = rows.getLong("total_record_count");
                Long records = rows.wasNull() ? null : count;
                result.add(new HistoryRow(rows.getLong("snapshot_id"), rows.getLong("schema_id"),
                        rows.getString("commit_kind"), records));
            }
            return List.copyOf(result);
        }
    }

    @Test
    void publishedDatasetHoldsExactOriginalRowsUntilRetirementAndRechecksSourceAccess() throws Exception {
        verifyHistoricalDataset(false);
    }

    @Test
    void mixedPaimonAndIcebergDatasetReadsBothHistoricalSnapshotsAndRetiresBothOwners() throws Exception {
        verifyHistoricalDataset(true);
    }

    @Test
    void threeFormatSnapshotReadsExactOriginalSourceVectorThroughIndependentNativeWorkers() throws Exception {
        try (var minio = minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.allowCatalog("dataset_lance", "default");
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                declarePaimonCatalog(processes, endpoint);
                processes.command("CREATE CATALOG dataset_lance WITH ('connector'='lance','warehouse'='"
                        + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')", FLIGHT);
                processes.command("CREATE SCHEMA IF NOT EXISTS dataset_lance.default", FLIGHT);
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);

                // Real versioned SDK Paimon publication, and ordinary public Native SQL
                // writes into local Iceberg and managed Lance. No private route is enabled.
                var db = processes.metadataDataSource();
                var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
                var catalog = deployed.sourceDeclaration();
                var publications = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var old = publications.get(0);
                assertThat(old.sdkRows(db)).containsExactly(7L);
                assertThat(publications.get(1).sdkRows(db)).containsExactly(7L, 9L);
                String paimon = Long.toString(old.publication().snapshot());
                processes.command("CREATE TABLE " + ICEBERG_SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7), (9)", FLIGHT);
                String iceberg = Long.toString(scalar(processes, "SELECT snapshot_id FROM " + ICEBERG_SOURCE
                        + "$refs WHERE name='main'"));
                processes.command("CREATE TABLE " + LANCE_SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + LANCE_SOURCE + " VALUES (7), (9)", FLIGHT);
                var lance = lanceHead(db);

                // Latest Paimon would add 9; latest Iceberg or Lance would
                // duplicate 7. The retained source vector must do neither.
                processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7)", FLIGHT);
                processes.command("INSERT INTO " + LANCE_SOURCE + " VALUES (7)", FLIGHT);
                assertThat(lanceHead(db).version()).isGreaterThan(lance.version());
                assertThat(lanceHead(db).tableId()).isEqualTo(lance.tableId());

                var snapshots = Map.of(SOURCE, paimon, ICEBERG_SOURCE, iceberg,
                        LANCE_SOURCE, Long.toString(lance.version()));
                var retention = Instant.now().plus(Duration.ofMinutes(3));
                String query = "SELECT p.id AS id FROM " + SOURCE + " p JOIN " + ICEBERG_SOURCE
                        + " i ON p.id=i.id JOIN " + LANCE_SOURCE + " l ON p.id=l.id";
                String definition = JsonMapperFactory.shared().writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of(
                        "source_snapshots", snapshots, "source_query", query, "schema", Map.of("id", "BIGINT"),
                        "lineage", List.copyOf(snapshots.keySet()),
                        "retention_until_epoch_ms", retention.toEpochMilli(),
                        "read_strategy", "SNAPSHOT")));
                processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                        + definition.replace("'", "''") + "'", FLIGHT);
                processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
                assertThat(metadata.path("readStrategy").asText()).isEqualTo("SNAPSHOT");
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                assertThat(metadata.path("manifestSha256").asText()).matches("[0-9a-f]{64}");
                for (String absent : List.of("jobId", "generation", "splitRowCounts", "orderVersion", "epoch")) {
                    assertThat(metadata.path(absent).isNull() || metadata.path(absent).isMissingNode()).isTrue();
                }
                requireSourceVersions(metadata.path("sourceVersions"), snapshots,
                        Map.of(SOURCE, "PAIMON", ICEBERG_SOURCE, "ICEBERG", LANCE_SOURCE, "LANCE"));
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                assertThat(activeIcebergOwners(processes, iceberg)).isOne();
                assertThat(activeLanceOwners(db, lance)).isOne();
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, db, request, old.sdkRows(db));

                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                await("release original three-format retention owners").pollInterval(Duration.ofSeconds(2))
                        .atMost(remainingUntil(retention.plus(RETIREMENT_POLL_TOLERANCE)))
                        .untilAsserted(() -> assertThat(api.get(API).path("state").asText())
                                .isEqualTo("RETIRED"));
                assertThat(activeOwners(db, old.publication().fingerprint())).isZero();
                assertThat(activeIcebergOwners(processes, iceberg)).isZero();
                assertThat(activeLanceOwners(db, lance)).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Three-format Dataset process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    static GenericContainer<?> minioFixture() {
        return MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
    }

    static URI startVersionedMinio(GenericContainer<?> minio) {
        minio.start();
        var endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
        try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
            objects.createBucket(r -> r.bucket("fixture-bucket"));
            objects.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                    v.status(BucketVersioningStatus.ENABLED)));
        }
        return endpoint;
    }

    static void declarePaimonCatalog(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        declarePaimonCatalog(processes, endpoint, "lake", "warehouse");
    }

    static void declarePaimonCatalog(IndependentLocalProcesses processes, URI endpoint,
            String name, String prefix) throws Exception {
        processes.command("CREATE CATALOG " + name + " WITH ('connector'='paimon','metastore'='pangrova',"
                + "'warehouse'='s3://fixture-bucket/" + prefix + "','native.storage.s3.endpoint'='" + endpoint + "',"
                + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                + "'native.storage.s3.tls-enabled'='false','native.storage.s3.access-key'='minioadmin',"
                + "'native.storage.s3.secret-key'='minioadmin')", FLIGHT);
    }

    private record LanceHead(String tableId, long version) {}

    private static LanceHead lanceHead(DataSource db) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT table_id, visible_version FROM managed_source_heads
                WHERE catalog_name='dataset_lance' AND schema_name='default' AND table_name='reference_source'
                """); var rows = q.executeQuery()) {
            assertThat(rows.next()).isTrue();
            var head = new LanceHead(rows.getString(1), rows.getLong(2));
            assertThat(rows.next()).isFalse();
            assertThat(head.version()).isPositive();
            return head;
        }
    }

    private static long activeLanceOwners(DataSource db, LanceHead head) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT count(*) FROM managed_source_retained_snapshot_pins
                WHERE table_id=? AND published_version=? AND released_at IS NULL
                """)) {
            q.setString(1, head.tableId());
            q.setLong(2, head.version());
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private void verifyHistoricalDataset(boolean mixed) throws Exception {
        try (var minio = minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                if (!mixed) processes.enablePhysicalDatasetQualification();
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                declarePaimonCatalog(processes, endpoint);
                if (mixed) processes.startSecondWorker();
                var db = processes.metadataDataSource();
                var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
                var catalog = deployed.sourceDeclaration();
                var publications = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var old = publications.get(0);
                var current = publications.get(1);
                var expected = old.sdkRows(db);
                assertThat(expected).containsExactly(7L);
                assertThat(current.sdkRows(db)).containsExactly(7L, 9L);
                String snapshot = Long.toString(old.publication().snapshot());
                String icebergSnapshot = null;
                String indexOwner = null;
                if (mixed) {
                    processes.command("CREATE TABLE " + ICEBERG_SOURCE + " (id BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7), (9)", FLIGHT);
                    icebergSnapshot = Long.toString(scalar(processes, "SELECT snapshot_id FROM "
                            + ICEBERG_SOURCE + "$refs WHERE name='main'"));
                    indexOwner = retainIndependentOwners(processes, icebergSnapshot);
                }
                var retention = Instant.now().plus(Duration.ofMinutes(3));
                publish(processes, 1, snapshot, icebergSnapshot, retention);
                if (mixed) {
                    // A latest Iceberg scan would duplicate the historical Paimon row. A latest
                    // Paimon scan would include row 9. The retained join must do neither.
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7)", FLIGHT);
                    verifyIndependentOwners(processes, icebergSnapshot, indexOwner, 1);
                }
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                requireSnapshotMetadata(metadata, snapshot, icebergSnapshot);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                // Establish both independent owners before the bounded Native query/drain round.
                var firstRetirementDeadline = retention.plus(RETIREMENT_POLL_TOLERANCE);
                var secondRetention = firstRetirementDeadline.plus(SURVIVING_OWNER_OBSERVATION);
                publish(processes, 2, snapshot, icebergSnapshot, secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                if (mixed) verifyIndependentOwners(processes, icebergSnapshot, indexOwner, 2);
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, db, request, expected);
                if (!mixed) verifyPhysicalPages(processes, api, request.path("manifestSha256").asText(), expected);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                var grants = new JdbcGrantStore(db);
                assertThat(grants.revokeGrants("spec_process_operator", Privilege.ALL, "lake", "*", "*")).isOne();
                var denied = api.request("POST", API + "/open-snapshot", request);
                assertThat(denied.statusCode()).as(denied.body()).isEqualTo(403);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                grants.addGrant(PrivilegeGrant.of("spec_process_operator", Privilege.ALL, "CATALOG",
                        "lake", "*", "*", null));
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                await("release only the retired Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2)).atMost(remainingUntil(firstRetirementDeadline))
                        .untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention).isBefore(secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                if (mixed) verifyIndependentOwners(processes, icebergSnapshot, indexOwner, 1);
                var secondApi = VERSIONS + "2";
                var secondMetadata = api.get(secondApi);
                requireSnapshotMetadata(secondMetadata, snapshot, icebergSnapshot);
                assertThat(secondMetadata.path("manifestSha256")).isNotEqualTo(metadata.path("manifestSha256"));
                assertThat(Instant.now()).isBefore(secondRetention);
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 2", FLIGHT);
                await("release the second Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2))
                        .atMost(remainingUntil(secondRetention.plus(RETIREMENT_POLL_TOLERANCE)))
                        .untilAsserted(() ->
                                assertThat(api.get(secondApi).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isZero();
                if (mixed) {
                    String attempt = indexOwner;
                    String selected = icebergSnapshot;
                    await("release the drained scalar build separately from both Dataset versions")
                            .atMost(Duration.ofMinutes(2))
                            .until(() -> "RELEASED".equals(indexHold(processes, selected, attempt)));
                    verifyIndependentOwners(processes, icebergSnapshot, indexOwner, 0);
                    assertThat(scalar(processes, "SELECT COUNT(*) FROM " + ICEBERG_SOURCE
                            + " FOR VERSION AS OF " + icebergSnapshot)).isEqualTo(2);
                    assertThat(scalar(processes, "SELECT COUNT(*) FROM " + ICEBERG_SOURCE)).isEqualTo(3);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Dataset process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String retainIndependentOwners(IndependentLocalProcesses processes, String snapshot)
            throws Exception {
        processes.command("ALTER TABLE " + ICEBERG_SOURCE + " CREATE TAG training_review", FLIGHT);
        processes.query("CREATE BRANCH audit_history ON " + ICEBERG_SOURCE + " FROM TAG training_review", FLIGHT);
        processes.query("CREATE INDEX training_lookup ON " + ICEBERG_SOURCE + " (id) USING HASH", FLIGHT);
        var id = await("published independent scalar owner").atMost(Duration.ofMinutes(1)).until(() -> {
            try (var c = processes.metadataDataSource().getConnection(); var sql = c.createStatement();
                 var rows = sql.executeQuery("""
                         SELECT index_id FROM index_descriptors
                         WHERE catalog_name='spec_catalog' AND schema_name='default'
                           AND table_name='paimon_dataset_labels' AND index_name='training_lookup' AND state='READY'
                         """)) {
                if (!rows.next()) return null;
                String identifier = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return identifier;
            }
        }, java.util.Objects::nonNull);
        verifyIndependentOwners(processes, snapshot, id, 0);
        return id;
    }

    private static String indexHold(IndependentLocalProcesses processes, String snapshot, String index)
            throws Exception {
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement("""
                SELECT state FROM index_scalar_snapshot_pins
                WHERE index_id=? AND source_snapshot=? AND generation=0 AND physical_owner_identity IS NOT NULL
                """)) {
            query.setString(1, index);
            query.setString(2, snapshot);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                String state = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return state;
            }
        }
    }

    /** The build pin has its own lifetime. Only a durable release authorizes its absence from the SDK. */
    private static void verifyIndependentOwners(IndependentLocalProcesses processes, String snapshot, String index,
            int datasets) throws Exception {
        long expected = Long.parseLong(snapshot);
        String state = await("settled scalar hold").atMost(Duration.ofSeconds(10))
                .until(() -> indexHold(processes, snapshot, index), value -> !"RELEASING".equals(value));
        assertThat(state).isIn("DRAINED", "RELEASED");
        int builds = "RELEASED".equals(state) ? 0 : 1;
        if (datasets == 2) assertThat(builds).isOne();
        try (var sdk = new org.apache.iceberg.jdbc.JdbcCatalog()) {
            sdk.initialize("spec_catalog", Map.of("uri", processes.hostJdbcUrl(), "jdbc.user", "pangrova",
                    "jdbc.password", "pangrova_test", "jdbc.schema-version", "V1",
                    "warehouse", processes.warehouse().toString()));
            var name = org.apache.iceberg.catalog.TableIdentifier.of("default", "paimon_dataset_labels");
            var table = sdk.loadTable(name);
            var refs = table.refs();
            assertThat(refs.get("audit_history").isBranch()).isTrue();
            assertThat(refs.get("audit_history").snapshotId()).isEqualTo(expected);
            assertThat(refs.get("training_review").isTag()).isTrue();
            assertThat(refs.get("training_review").snapshotId()).isEqualTo(expected);
            var owners = refs.entrySet().stream().filter(e -> e.getValue().isTag()
                    && e.getValue().snapshotId() == expected).map(Map.Entry::getKey).toList();
            assertThat(owners).hasSize(1 + builds + datasets);
            var matches = owners.stream().map(tag -> org.pangrova.common.connector.SnapshotPinTags.decode(tag, index))
                    .filter(java.util.Objects::nonNull).toList();
            assertThat(matches).hasSize(builds);
            assertThat(matches).allSatisfy(pin -> assertThat(pin.snapshotToken()).isEqualTo(snapshot));
            assertThat(table.snapshot(expected)).isNotNull();
            org.slf4j.LoggerFactory.getLogger(IndependentPaimonDatasetSnapshotE2ETest.class).info(
                    "Cross-domain snapshot={} index={} build={} tags={} datasets={}", snapshot, index, state,
                    owners.size(), datasets);
        }
        assertThat(activeIcebergOwners(processes, snapshot)).isEqualTo(1L + builds + datasets);
    }

    /** The private cursor must read the original SDK-published row after a later append. */
    private static void verifyPhysicalPages(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String manifest, List<Long> expected) throws Exception {
        String memberPath = API + "/qualification/physical-member";
        String pagePath = API + "/qualification/physical-page";
        var first = IndependentPhysicalDatasetE2ETest.discover(api, memberPath, manifest, null);
        assertThat(first.confirmedPosition()).isEqualTo(-1);
        var confirmed = new ArrayList<Long>();
        var checkpoint = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, first, 1, confirmed);
        assertThat(checkpoint.confirmedPosition()).isZero();
        assertThat(checkpoint.exhausted()).isFalse();
        assertThat(confirmed).containsExactlyElementsOf(expected);
        var replay = new ArrayList<Long>();
        assertThat(IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, first, 1, replay)).isEqualTo(checkpoint);
        assertThat(replay).containsExactlyElementsOf(expected);
        var end = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, checkpoint, 1, confirmed);
        assertThat(end.exhausted()).isTrue();
        assertThat(confirmed).containsExactlyElementsOf(expected);
        var done = api.json("POST", memberPath, JsonMapperFactory.shared().valueToTree(Map.of(
                "manifestSha256", manifest, "checkpointToken", end.token())));
        assertThat(done.path("complete").asBoolean()).isTrue();
        assertThat(done.path("planSha256").asText()).isEqualTo(first.planSha256());
        assertThat(api.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
    }

    private static Duration remainingUntil(Instant deadline) {
        Duration remaining = Duration.between(Instant.now(), deadline);
        if (remaining.isNegative() || remaining.isZero()) {
            throw new IllegalStateException("Dataset retirement observation deadline already elapsed: " + deadline);
        }
        return remaining;
    }

    private static void requireSnapshotMetadata(JsonNode metadata, String snapshot, String icebergSnapshot) {
        assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
        assertThat(metadata.path("readStrategy").asText()).isEqualTo("SNAPSHOT");
        assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
        for (String absent : List.of("jobId", "generation", "splitRowCounts", "orderVersion", "epoch")) {
            assertThat(metadata.path(absent).isNull() || metadata.path(absent).isMissingNode()).isTrue();
        }
        assertThat(metadata.path("manifestSha256").asText()).matches("[0-9a-f]{64}");
        Map<String, String> snapshots = icebergSnapshot == null ? Map.of(SOURCE, snapshot)
                : Map.of(SOURCE, snapshot, ICEBERG_SOURCE, icebergSnapshot);
        Map<String, String> formats = icebergSnapshot == null ? Map.of(SOURCE, "PAIMON")
                : Map.of(SOURCE, "PAIMON", ICEBERG_SOURCE, "ICEBERG");
        requireSourceVersions(metadata.path("sourceVersions"), snapshots, formats);
    }

    static void requireSourceVersions(JsonNode observed, Map<String, String> snapshots, Map<String, String> formats) {
        assertThat(formats.keySet()).isEqualTo(snapshots.keySet());
        var expected = snapshots.entrySet().stream().sorted(Map.Entry.comparingByKey(
                org.pangrova.common.text.Utf8Order::compareUnsigned))
                .map(row -> Map.of("sourceId", row.getKey(), "format", formats.get(row.getKey()),
                        "snapshot", row.getValue())).toList();
        JsonNode canonical = JsonMapperFactory.shared().valueToTree(expected);
        assertThat(observed).isEqualTo(canonical);
    }

    private static void readAndDrain(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            DataSource db, JsonNode request, List<Long> expected) throws Exception {
        var opened = api.json("POST", API + "/open-snapshot", request);
        assertThat(opened.path("manifestSha256")).isEqualTo(request.path("manifestSha256"));
        String readId = opened.path("readId").asText();
        assertThat(readId).isNotBlank();
        var result = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"), ResultEndpoint.class);
        assertThat(result.protocol()).isEqualTo(FLIGHT.value());
        var actual = new ArrayList<Long>();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
             var stream = client.openResult(result, opened.path("admissionDeadlineEpochMs").asLong())) {
            assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id");
            while (stream.next()) actual.add(((Number) stream.value(0)).longValue());
        }
        // Ordinary snapshots guarantee exact rows, not a global row order.
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        await("ordinary snapshot query terminal success").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                .isEqualTo(204);
        await("ordinary retained snapshot read drains").atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(readState(db, ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
    }

    static String readState(DataSource db, String tenant, String readId) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE tenant_id=? AND read_id=?")) {
            query.setString(1, tenant);
            query.setString(2, readId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                String state = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return state;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, int version, String snapshot,
            String icebergSnapshot, Instant until) throws Exception {
        Map<String, String> sourceSnapshots = icebergSnapshot == null ? Map.of(SOURCE, snapshot)
                : Map.of(SOURCE, snapshot, ICEBERG_SOURCE, icebergSnapshot);
        String sql = icebergSnapshot == null ? "SELECT id FROM " + SOURCE
                : "SELECT p.id AS id FROM " + SOURCE + " p JOIN " + ICEBERG_SOURCE + " i ON p.id=i.id";
        String definition = JsonMapperFactory.shared().writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of(
                "source_snapshots", sourceSnapshots, "source_query", sql,
                "schema", Map.of("id", "BIGINT"), "lineage", List.copyOf(sourceSnapshots.keySet()),
                "retention_until_epoch_ms", until.toEpochMilli(), "read_strategy", "SNAPSHOT")));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION " + version + " AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION " + version, FLIGHT);
    }

    private static long activeIcebergOwners(IndependentLocalProcesses processes, String snapshot) throws Exception {
        return scalar(processes, "SELECT COUNT(*) FROM " + ICEBERG_SOURCE
                + "$refs WHERE type='TAG' AND snapshot_id=" + snapshot);
    }

    private static long scalar(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            long value = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            return value;
        }
    }

    private static long activeOwners(DataSource db, String fingerprint) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT count(*) FROM paimon_retained_publication_owners
                WHERE tenant_id=? AND fingerprint=? AND owner_id LIKE 'training-dataset:%' AND revoked_at IS NULL
                """)) {
            q.setString(1, ProcessSecurityAuthority.TENANT);
            q.setString(2, fingerprint);
            try (var r = q.executeQuery()) {
                assertThat(r.next()).isTrue();
                return r.getLong(1);
            }
        }
    }
}
