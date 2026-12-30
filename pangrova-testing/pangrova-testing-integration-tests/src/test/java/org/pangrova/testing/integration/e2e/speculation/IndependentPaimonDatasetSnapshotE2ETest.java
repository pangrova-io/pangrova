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
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.server.coordinator.bootstrap.SdkCompactionFixtureManifest;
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
public class IndependentPaimonDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.paimon_dataset";
    private static final String VERSIONS = "/v1/training-datasets/spec_catalog/default/paimon_dataset/versions/";
    private static final String API = VERSIONS + "1";
    private static final String SOURCE = "lake.db.docs";
    private static final String ICEBERG_SOURCE = "ice_source.default.paimon_dataset_labels";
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
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        datasetTableSql("lake"));
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                processes.startSecondWorker();
                var published = publishForSql(processes, "lake");
                var expected = published.stream().map(original -> {
                    var snapshot = original.acceptedSdkSnapshot();
                    return new HistoryRow(snapshot.id(), snapshot.schemaId(), snapshot.commitKind().name(),
                            snapshot.totalRecordCount());
                }).toList();
                var table = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
                var boundary = processes.paimon("lake")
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
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        datasetTableSql("lake"));
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                processes.startSecondWorker();
                var issued = publishForSql(processes, "lake");
                var table = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
                var host = processes.paimon("lake");
                var selected = host.select(table, java.util.OptionalLong.empty()).orElseThrow();
                var old = sdkManifest(host, objects, issued.get(0));
                var current = sdkManifest(host, objects, issued.get(1));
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
    private Oracle sdkManifest(ProcessPaimonCatalog host, S3Client objects, Published published)
            throws Exception {
        var publication = published.publication();
        var snapshot = published.acceptedSdkSnapshot();
        var warehouse = Files.createTempDirectory(drafts, "metadata-");
        var table = warehouse.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        String manifestKey = null;
        String manifestVersion = null;
        var receipts = host.original(publication).members();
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
        assertThat(host.original(publication).members()).isEqualTo(receipts);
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
        try (var storage = IndependentStageStorage.frozenManagedDataset();
             var minio = minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.allowCatalog("dataset_lance", "default");
                processes.allowCatalog("ice_source", "default");
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        datasetTableSql("lake"));
                processes.enableOrdinaryWriteReceipts();
                processes.configureStageStorage(storage);
                processes.startCoordinatorAndFirstWorker();
                ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "session");
                ManagedDatasetCatalogFixture.declare(processes, storage, "ice_source", storage.sourceBucket(), "warehouse");
                processes.verifyProvisionedPaimon();
                processes.command("CREATE CATALOG dataset_lance WITH ('connector'='lance','warehouse'='"
                        + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')", FLIGHT);
                processes.command("CREATE SCHEMA IF NOT EXISTS dataset_lance.default", FLIGHT);
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);

                // Real versioned SDK Paimon publication, and ordinary public Native SQL
                // writes into local Iceberg and managed Lance. No private route is enabled.
                var publications = publishWithBothSources(processes, storage);
                var old = publications.get(0);
                assertThat(old.sdkRows()).containsExactly(7L);
                assertThat(publications.get(1).sdkRows()).containsExactly(7L, 9L);
                String paimon = Long.toString(old.publication().snapshot());
                processes.command("CREATE TABLE " + ICEBERG_SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7), (9)", FLIGHT);
                String iceberg = Long.toString(scalar(processes, "SELECT snapshot_id FROM " + ICEBERG_SOURCE
                        + "$refs WHERE name='main'"));
                processes.command("CREATE TABLE " + LANCE_SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + LANCE_SOURCE + " VALUES (7), (9)", FLIGHT);
                var lance = processes.lance("dataset_lance", "default", "reference_source").reference();

                // Latest Paimon would add 9; latest Iceberg or Lance would
                // duplicate 7. The retained source vector must do neither.
                processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7)", FLIGHT);
                processes.command("INSERT INTO " + LANCE_SOURCE + " VALUES (7)", FLIGHT);
                var latest = processes.lance("dataset_lance", "default", "reference_source").reference();
                assertThat(latest.version()).isGreaterThan(lance.version());
                assertThat(latest.tableId()).isEqualTo(lance.tableId());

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
                assertThat(activeIcebergOwners(processes, iceberg)).isOne();
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, API, request, old.sdkRows());

                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                await("release original three-format retention owners").pollInterval(Duration.ofSeconds(2))
                        .atMost(remainingUntil(retention.plus(RETIREMENT_POLL_TOLERANCE)))
                        .untilAsserted(() -> assertThat(api.get(API).path("state").asText())
                                .isEqualTo("RETIRED"));
                assertThat(activeIcebergOwners(processes, iceberg)).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Three-format Dataset process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static List<Long> exactIds(IndependentLocalProcesses processes, String sql) throws Exception {
        var ids = new ArrayList<Long>();
        String id;
        try (var c = processes.openJdbc(); var statement = c.createStatement();
                var rows = statement.executeQuery(sql)) {
            id = statement.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            while (rows.next()) ids.add(rows.getLong("id"));
        }
        await("release retained read " + id).atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(processes.status(id).drained()).isTrue();
            assertThat(processes.history(id).retired()).contains(true);
        });
        return ids;
    }

    /** Replacing any current version cannot redirect a retained SQL or SDK read. */
    public static void verifyOriginalObjectVersions() throws Exception {
        String bucket = "fixture-bucket";
        try (var minio = minioFixture();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(credentials).build()) {
                processes.allowCatalog("lake", "db");
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        datasetTableSql("lake"));
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                processes.startSecondWorker();
                var snapshots = publishForSql(processes, "lake");
                String oldQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF "
                        + snapshots.get(0).publication().snapshot() + " ORDER BY id";
                String newQuery = "SELECT id FROM lake.db.docs FOR VERSION AS OF "
                        + snapshots.get(1).publication().snapshot() + " ORDER BY id";
                assertThat(exactIds(processes, oldQuery)).containsExactly(7L);
                var firstFile = objects.getObjectAsBytes(r -> r.bucket(bucket).key(snapshots.get(0).key()));
                String originalVersion = firstFile.response().versionId();
                assertThat(originalVersion).isNotBlank().isNotEqualTo("null");
                var first = snapshots.get(0);
                assertThat(first.host().original(first.publication()).members()).anyMatch(member ->
                        URI.create(member.uri()).getRawPath().equals("/" + first.key())
                                && member.version().equals(originalVersion));
                var a = firstFile.asByteArray();
                var b = objects.getObjectAsBytes(r -> r.bucket(bucket).key(snapshots.get(1).key())).asByteArray();
                assertThat(a).hasSameSizeAs(b).isNotEqualTo(b);
                var originals = objects.listObjectsV2Paginator(r -> r.bucket(bucket)).contents().stream().toList();
                for (var file : originals) {
                    byte[] replacement = file.key().equals(snapshots.get(0).key()) ? b
                            : file.key().equals(snapshots.get(1).key()) ? a : new byte[Math.toIntExact(file.size())];
                    var old = objects.headObject(r -> r.bucket(bucket).key(file.key()));
                    assertThat(replacement.length).isEqualTo(old.contentLength().intValue());
                    var replaced = objects.putObject(r -> r.bucket(bucket).key(file.key()),
                            software.amazon.awssdk.core.sync.RequestBody.fromBytes(replacement));
                    assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(old.versionId());
                }
                assertThat(objects.getObjectAsBytes(r -> r.bucket(bucket).key(snapshots.get(0).key())).asByteArray())
                        .containsExactly(b);
                var historicalRows = snapshots.get(0).sdkRows();
                var currentRows = snapshots.get(1).sdkRows();
                assertThat(historicalRows).containsExactly(7L);
                assertThat(currentRows).containsExactly(7L, 9L);
                assertThat(exactIds(processes, oldQuery)).isEqualTo(historicalRows);
                assertThat(exactIds(processes, newQuery)).isEqualTo(currentRows);
                assertThat(exactIds(processes, "SELECT id FROM lake.db.docs ORDER BY id")).isEqualTo(currentRows);
                assertThatThrownBy(() -> exactIds(processes, "SELECT id FROM lake.db.docs FOR VERSION AS OF 999"))
                        .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("No exact accepted Paimon snapshot");
                var deleted = objects.deleteObject(r -> r.bucket(bucket).key(snapshots.get(0).key())
                        .versionId(originalVersion));
                assertThat(deleted.versionId()).isEqualTo(originalVersion);
                assertThat(objects.getObjectAsBytes(r -> r.bucket(bucket).key(snapshots.get(0).key())).asByteArray())
                        .containsExactly(b);
                assertThatThrownBy(() -> exactIds(processes, oldQuery)).isInstanceOf(java.sql.SQLException.class);
                await("missing historical object releases the execution").atMost(Duration.ofSeconds(60))
                        .untilAsserted(() -> assertThat(processes.activeTenantReservations()).isZero());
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
        processes.declarePaimonFixture(PaimonQualificationCatalog.minio(name, prefix, endpoint));
    }


    private static String datasetTableSql(String catalog) {
        return "CREATE TABLE " + catalog + ".db.docs (id BIGINT) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000')";
    }

    record Published(ProcessPaimonCatalog host, org.pangrova.protocol.catalog.PaimonRetainedPublication publication,
            String key) {
        org.apache.paimon.Snapshot acceptedSdkSnapshot() {
            return host.snapshot(publication);
        }

        List<Long> sdkRows() throws Exception {
            return host.rows(publication).stream().map(row -> row.getLong("id")).sorted().toList();
        }
    }

    static List<Published> publishForSql(IndependentLocalProcesses processes, String catalog) throws Exception {
        var reports = Files.createTempDirectory(processes.warehouse(), "paimon-preflight-");
        var report = PaimonSdkPreflight.unqualifiedCreate(processes, reports, catalog);
        processes.enrollPaimonCompaction(catalog, report);
        return publishWithEnrolledRoles(processes, catalog);
    }

    private static List<Published> publishWithBothSources(IndependentLocalProcesses processes,
            IndependentStageStorage storage) throws Exception {
        var reports = Files.createTempDirectory(processes.warehouse(), "mixed-originals-");
        var ice = ManagedDatasetCatalogFixture.emptySource(processes, storage, "ice_source", reports);
        var paimon = PaimonSdkPreflight.unqualifiedCreate(processes, reports, "lake");
        processes.enrollSdkCompaction(Map.of(
                SdkCompactionFixtureManifest.ICEBERG, new IndependentLocalProcesses.SdkCatalog("ice_source", ice),
                SdkCompactionFixtureManifest.PAIMON, new IndependentLocalProcesses.SdkCatalog("lake", paimon)));
        return publishWithEnrolledRoles(processes, "lake");
    }

    private static List<Published> publishWithEnrolledRoles(IndependentLocalProcesses processes, String catalog)
            throws Exception {
        String name = catalog + ".db.docs";
        processes.command(datasetTableSql(catalog), FLIGHT);
        var host = processes.paimon(catalog);
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        var result = new ArrayList<Published>();
        var keys = new java.util.HashSet<String>();
        assertThat(host.initial(key)).isPresent();
        for (long value : List.of(7L, 9L)) {
            var write = processes.command("INSERT INTO " + name + " VALUES (" + value + ")", FLIGHT);
            var publication = host.select(key, java.util.OptionalLong.empty()).orElseThrow().publication();
            var original = host.original(publication);
            if (!result.isEmpty()) {
                var prior = result.get(0).publication();
                assertThat(publication.root().tableUuid()).isEqualTo(prior.root().tableUuid());
                assertThat(publication.snapshot()).isGreaterThan(prior.snapshot());
                assertThat(publication.revision()).isNotEqualTo(prior.revision());
                assertThat(original.request().original().parentRevision()).isEqualTo(prior.revision());
                assertThat(original.request().original().parentSnapshot()).isEqualTo(prior.snapshot());
            }
            var files = original.members().stream().filter(member -> URI.create(member.uri()).getRawPath()
                    .endsWith(".parquet")).filter(member -> keys.add(member.uri())).toList();
            assertThat(files).hasSize(1);
            var file = files.get(0);
            requireWorkerReceipt(processes, write.queryId(), publication, file);
            result.add(new Published(host, publication, URI.create(file.uri()).getRawPath().substring(1)));
        }
        for (var published : result) {
            var exact = published.publication();
            assertThat(host.select(key, java.util.OptionalLong.of(exact.snapshot())).orElseThrow().publication())
                    .isEqualTo(exact);
            assertThat(published.acceptedSdkSnapshot().id()).isEqualTo(exact.snapshot());
        }
        assertThat(result.get(0).sdkRows()).containsExactly(7L);
        assertThat(result.get(1).sdkRows()).containsExactly(7L, 9L);
        return List.copyOf(result);
    }

    /** An SDK row proves contents; only the actual assigned Worker's receipt proves who published the file. */
    private static void requireWorkerReceipt(IndependentLocalProcesses processes, String queryId,
            PaimonRetainedPublication publication, CatalogObjectMembership.Receipt expected) {
        var originals = new java.util.HashSet<com.google.protobuf.ByteString>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            if (!queryId.equals(report.queryId()) || report.writeResult() == null) continue;
            // Managed INSERT sends exactly one original SDK receipt per winning task, not generic connector fragments.
            assertThat(report.writeResult().commitFragments()).isEmpty();
            var wire = report.writeResult().commitMetadata();
            if (!PaimonWorkerWriteReceipt.isEnvelope(wire)) continue;
            var receipt = PaimonWorkerWriteReceipt.decode(wire);
            if (!expected.uri().equals(receipt.object().uri())) continue;
            assertThat(report.terminalEvidence()).isNotNull();
            assertThat(receipt.seal().getAttempt()).isEqualTo(report.terminalEvidence().report().getAttempt());
            assertThat(receipt.object().toMembershipReceipt(publication.root().scope())).isEqualTo(expected);
            originals.add(com.google.protobuf.ByteString.copyFrom(wire));
        }
        // The transport may redeliver an identical terminal report, but never a second original.
        assertThat(originals).as("acknowledged Worker receipt for %s", expected.uri()).hasSize(1);
    }

    public static void verifyHistoricalDataset(boolean mixed) throws Exception {
        try (var storage = IndependentStageStorage.frozenManagedDataset();
             var minio = minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        datasetTableSql("lake"));
                processes.enableOrdinaryWriteReceipts();
                if (!mixed) processes.enablePhysicalDatasetQualification();
                Path releaseCut = null;
                if (mixed) {
                    processes.allowCatalog("ice_source", "default");
                    releaseCut = processes.enableCoordinatorQualification(PaimonMixedReleaseCutMain.class,
                            PaimonMixedReleaseCutMain.DIRECTORY, "paimon-mixed-release", ProcessMutationFaults.class);
                }
                processes.configureStageStorage(storage);
                processes.startCoordinatorAndFirstWorker();
                ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(),
                        "session");
                if (mixed) ManagedDatasetCatalogFixture.declare(processes, storage, "ice_source", storage.sourceBucket(),
                        "warehouse");
                processes.verifyProvisionedPaimon();
                processes.startSecondWorker();
                List<Published> publications;
                if (mixed) {
                    publications = publishWithBothSources(processes, storage);
                } else {
                    publications = publishForSql(processes, "lake");
                }
                var old = publications.get(0);
                var current = publications.get(1);
                var expected = old.sdkRows();
                assertThat(expected).containsExactly(7L);
                assertThat(current.sdkRows()).containsExactly(7L, 9L);
                String snapshot = Long.toString(old.publication().snapshot());
                String icebergSnapshot = null;
                if (mixed) {
                    processes.command("CREATE TABLE " + ICEBERG_SOURCE + " (id BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7), (9)", FLIGHT);
                    icebergSnapshot = Long.toString(scalar(processes, "SELECT snapshot_id FROM "
                            + ICEBERG_SOURCE + "$refs WHERE name='main'"));
                }
                var retention = Instant.now().plus(Duration.ofMinutes(3));
                if (mixed) Files.createFile(releaseCut.resolve("observe"));
                publish(processes, 1, snapshot, icebergSnapshot, retention);
                if (mixed) {
                    // A latest Iceberg scan would duplicate the historical Paimon row. A latest
                    // Paimon scan would include row 9. The retained join must do neither.
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7)", FLIGHT);
                }
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                requireSnapshotMetadata(metadata, snapshot, icebergSnapshot);
                // Establish both independent owners before the bounded Native query/drain round.
                var firstRetirementDeadline = retention.plus(mixed ? RETIREMENT_POLL_TOLERANCE.multipliedBy(2) : RETIREMENT_POLL_TOLERANCE);
                var secondRetention = firstRetirementDeadline.plus(SURVIVING_OWNER_OBSERVATION);
                publish(processes, 2, snapshot, icebergSnapshot, secondRetention);
                var firstOwner = requireActiveOwner(processes, 1, old.publication());
                var secondOwner = requireActiveOwner(processes, 2, old.publication());
                assertThat(firstOwner.owner()).isNotEqualTo(secondOwner.owner());
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, API, request, expected);
                if (!mixed) verifyPhysicalPages(processes, api, request.path("manifestSha256").asText(), expected);
                processes.revokeTenantMembership();
                var denied = api.request("POST", API + "/open-snapshot", request);
                assertThat(denied.statusCode()).as(denied.body()).isEqualTo(403);
                processes.stagePrivilege("GRANT TENANT \"" + ProcessSecurityAuthority.TENANT + "\" TO \""
                        + ProcessSecurityAuthority.USER + "\"");
                if (mixed) Files.createFile(releaseCut.resolve("armed"));
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                if (mixed) {
                    Path gate = releaseCut;
                    await("first physical member acknowledged by Rust, second still owned").pollDelay(Duration.ZERO)
                            .pollInterval(Duration.ofMillis(50)).atMost(remainingUntil(firstRetirementDeadline))
                            .until(() -> Files.isRegularFile(gate.resolve("half.row")));
                    assertThat(Instant.now()).isAfterOrEqualTo(retention).isBefore(secondRetention);
                    assertThat(requireActiveOwner(processes, 1, old.publication())).isEqualTo(firstOwner);
                    long predecessor = processes.coordinatorPid();
                    processes.restartStageCoordinatorKeepingWorkers(() -> Files.delete(gate.resolve("armed")));
                    assertThat(processes.coordinatorPid()).isNotEqualTo(predecessor);
                }
                await("release only the retired Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2)).atMost(remainingUntil(firstRetirementDeadline))
                        .untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention).isBefore(secondRetention);
                if (mixed) PaimonMixedReleaseCutMain.requireRecovered(releaseCut);
                var secondApi = VERSIONS + "2";
                var secondMetadata = api.get(secondApi);
                requireSnapshotMetadata(secondMetadata, snapshot, icebergSnapshot);
                assertThat(secondMetadata.path("manifestSha256")).isNotEqualTo(metadata.path("manifestSha256"));
                assertThat(processes.datasetEvidence(DATASET, 1, SOURCE, "").retired()).isTrue();
                assertThat(requireActiveOwner(processes, 2, old.publication())).isEqualTo(secondOwner);
                assertThat(Instant.now()).isBefore(secondRetention);
                var secondRequest = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", secondMetadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, secondApi, secondRequest, expected);
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 2", FLIGHT);
                await("release the second Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2))
                        .atMost(remainingUntil(secondRetention.plus(RETIREMENT_POLL_TOLERANCE)))
                        .untilAsserted(() ->
                                assertThat(api.get(secondApi).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(secondRetention);
                assertThat(processes.datasetEvidence(DATASET, 2, SOURCE, "").retired()).isTrue();
                if (mixed) {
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

    private static ProcessMetaAuthority.DatasetPin requireActiveOwner(IndependentLocalProcesses processes,
            long version, PaimonRetainedPublication original) throws Exception {
        var evidence = processes.datasetEvidence(DATASET, version, SOURCE, "");
        assertThat(evidence.held()).isTrue();
        var pin = evidence.paimon().orElseThrow();
        assertThat(pin.owner()).isNotBlank();
        assertThat(pin.table()).isEqualTo(original.root().tableUuid());
        assertThat(pin.reference()).isEqualTo(original.revision());
        assertThat(pin.snapshot()).isEqualTo(original.snapshot());
        assertThat(pin.fingerprint()).isEqualTo(original.fingerprint());
        return pin;
    }

    private static void readAndDrain(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String versionPath, JsonNode request, List<Long> expected) throws Exception {
        var opened = api.json("POST", versionPath + "/open-snapshot", request);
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
                assertThat(processes.status(readId).drained()).isTrue());
    }

    private static void publish(IndependentLocalProcesses processes, int version, String snapshot,
            String icebergSnapshot, Instant until) throws Exception {
        Map<String, String> sourceSnapshots = icebergSnapshot == null ? Map.of(SOURCE, snapshot)
                : Map.of(SOURCE, snapshot, ICEBERG_SOURCE, icebergSnapshot);
        String sql = icebergSnapshot == null ? "SELECT id FROM " + SOURCE
                : "SELECT p.id AS id FROM " + ICEBERG_SOURCE + " i JOIN " + SOURCE + " p ON p.id=i.id";
        String definition = JsonMapperFactory.shared().writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of(
                "source_snapshots", sourceSnapshots, "source_query", sql,
                "schema", Map.of("id", "BIGINT"), "lineage", sourceSnapshots.keySet().stream().sorted().toList(),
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

}
