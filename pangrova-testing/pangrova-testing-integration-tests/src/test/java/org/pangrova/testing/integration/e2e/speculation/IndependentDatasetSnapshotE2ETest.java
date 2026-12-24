package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.testing.integration.catalog.DatasetProducerConsistencyFixture;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.awaitility.Awaitility.await;

/** Real ordinary query/Native/Flight read of a retained logical version, without export storage. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.reference_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/reference_dataset/versions/1";

    private enum Sources { ICEBERG, LANCE, ICEBERG_JOIN }

    @Test
    void snapshotDatasetPublishesAndReadsOldSourceWithoutMaterializationOrOrdinalClaim() throws Exception {
        verifySnapshot(Sources.ICEBERG);
    }

    @Test
    void managedLanceReadsRetainedManifestAndReleasesOnlyTheOriginalIncarnation() throws Exception {
        verifySnapshot(Sources.LANCE);
    }

    @Test
    void twoRetainedIcebergSourcesStreamThePublishedJoinAfterIndependentCommits() throws Exception {
        verifySnapshot(Sources.ICEBERG_JOIN);
    }

    @Test
    void icebergRetainedTensorValuesReachTheInstalledPythonWheel() throws Exception {
        verifyFixedTensorSnapshot(false);
    }

    @Test
    void lanceRetainedTensorValuesReachTheInstalledPythonWheel() throws Exception {
        verifyFixedTensorSnapshot(true);
    }

    @Test
    void icebergS3RetainedTensorValuesReachTheInstalledPythonWheel(@TempDir Path reports) throws Exception {
        verifyVersionedS3Tensors(false, reports);
    }

    @Test
    void lanceS3RetainedTensorValuesReachTheInstalledPythonWheel(@TempDir Path reports) throws Exception {
        verifyVersionedS3Tensors(true, reports);
    }

    private static void verifyVersionedS3Tensors(boolean lance, Path reports) throws Exception {
        String catalog = lance ? "dataset_lance" : "spec_catalog";
        String source = catalog + ".default.reference_source";
        String prefix = lance ? "tensor-lance" : "tensor-iceberg";
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var sourceProof = new S3TensorSourceWorkerProof();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            sourceProof.install(processes);
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                processes.allowCatalog(catalog, "default");
                processes.allowCatalog("spec_catalog", "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                if (lance) {
                    processes.startSecondWorker();
                    processes.enrollOrdinaryWorkers();
                    IndependentLancePartitionDatasetE2ETest.createLanceCatalog(processes, endpoint, catalog, prefix);
                } else {
                    IndependentIcebergWriteE2ETest.declareCatalog(processes, endpoint, catalog, prefix);
                    var db = processes.metadataDataSource();
                    var deployment = new PostgresCatalogDeploymentRepository(db)
                            .getCatalogDescriptor(catalog).orElseThrow().sourceDeclaration();
                    try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
                        sdk.initialize(catalog, deployment.properties());
                        if (!sdk.namespaceExists(Namespace.of("default"))) {
                            sdk.createNamespace(Namespace.of("default"));
                        }
                    }
                    processes.command("CREATE TABLE " + catalog + ".default.ordinary (id BIGINT)"
                            + " WITH ('format-version'='2')", FLIGHT);
                    var ordinary = new SourceTableKey(ProcessSecurityAuthority.TENANT,
                            new SchemaTableName("default", "ordinary"));
                    var reads = new JdbcIcebergOriginalWriteReads(db);
                    var refusal = assertThrows(IllegalStateException.class,
                            () -> reads.parent(deployment.deployment(), ordinary, OptionalLong.empty()));
                    assertThat(refusal.getMessage()).contains("No original accepted Iceberg write parent");
                    var report = Files.writeString(reports.resolve("ordinary-create.txt"), refusal.getMessage());
                    processes.enrollIcebergWrites(catalog, report);
                }
                processes.command("CREATE TABLE " + source
                        + " (id BIGINT, tensor VARBINARY, empty_tensor VARBINARY, tensor_shape ARRAY(INTEGER))"
                        + (lance ? "" : " WITH ('format-version'='2')"), FLIGHT);
                seedPartitionedTensorRows(processes, source);
                String incarnation = lance ? lanceIncarnation(processes) : "";
                long snapshot = tensorSourceVersion(processes, source, incarnation);
                assertThat(snapshot).isPositive();
                var original = objects.listObjectVersions(r -> r.bucket("fixture-bucket").prefix(prefix + "/"));
                assertThat(original.isTruncated()).isFalse();
                var originalData = original.versions().stream()
                        .filter(v -> v.key().endsWith(lance ? ".lance" : ".parquet")).toList();
                assertThat(originalData).isNotEmpty();
                for (var version : originalData) {
                    assertThat(version.versionId()).isNotBlank().isNotEqualTo("null");
                    assertThat(objects.headObject(r -> r.bucket("fixture-bucket").key(version.key())
                            .versionId(version.versionId())).versionId()).isEqualTo(version.versionId());
                }

                // Same public SQL / published Dataset / Flight / installed wheel contract as the local case.
                publishAndReadTensors(processes, source, snapshot,
                        new TensorReadOwner(lance ? "LANCE" : "ICEBERG", incarnation, sourceProof));
                assertThat(tensorSourceVersion(processes, source, incarnation)).isNotEqualTo(snapshot);
                assertThat(scalar(processes, "SELECT COUNT(*) FROM " + source)).isEqualTo(4);
                var latest = objects.listObjectVersions(r -> r.bucket("fixture-bucket").prefix(prefix + "/"));
                assertThat(latest.isTruncated()).isFalse();
                assertThat(latest.versions()).anySatisfy(version -> {
                    assertThat(version.key()).endsWith(lance ? ".lance" : ".parquet");
                    assertThat(originalData).noneMatch(old -> old.key().equals(version.key())
                            && old.versionId().equals(version.versionId()));
                    assertThat(version.versionId()).isNotBlank().isNotEqualTo("null");
                });
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("S3 Tensor Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static long tensorSourceVersion(IndependentLocalProcesses processes, String source, String incarnation)
            throws Exception {
        return incarnation.isEmpty()
                ? scalar(processes, "SELECT snapshot_id FROM " + source + "$refs WHERE name='main'")
                : metadataScalar(processes, "SELECT visible_version FROM managed_source_heads WHERE table_id=?",
                        incarnation);
    }

    private static void verifyFixedTensorSnapshot(boolean lance) throws Exception {
        String catalog = lance ? "dataset_lance" : "spec_catalog";
        String source = catalog + ".default.reference_source";
        try (var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.allowCatalog(catalog, "default");
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                if (lance) {
                    processes.command("CREATE CATALOG dataset_lance WITH ('connector'='lance','warehouse'='"
                            + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')", FLIGHT);
                    processes.command("CREATE SCHEMA IF NOT EXISTS dataset_lance.default", FLIGHT);
                }
                processes.startSecondWorker();
                processes.command("CREATE TABLE " + source
                        + " (id BIGINT, tensor VARBINARY, empty_tensor VARBINARY, tensor_shape ARRAY(INTEGER))",
                        FLIGHT);
                seedTensorRows(processes, source);
                long snapshot = lance ? metadataScalar(processes, "SELECT visible_version FROM managed_source_heads "
                        + "WHERE table_id=?", lanceIncarnation(processes))
                        : scalar(processes, "SELECT snapshot_id FROM " + source + "$refs WHERE name='main'");
                assertThat(snapshot).isPositive();
                publishAndReadTensors(processes, source, snapshot);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Tensor Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void paimonRetainedTensorValuesReachTheInstalledPythonWheel() throws Exception {
        String source = "lake.db.docs";
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var sourceProof = new S3TensorSourceWorkerProof();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            sourceProof.install(processes);
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.allowCatalog("spec_catalog", "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", FLIGHT);
                processes.startSecondWorker();
                processes.command("CREATE TABLE " + source
                        + " (id BIGINT, tensor VARBINARY, empty_tensor VARBINARY, tensor_shape ARRAY(INTEGER))"
                        + " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')", FLIGHT);
                seedPartitionedTensorRows(processes, source);
                var db = processes.metadataDataSource();
                var catalog = new PostgresCatalogDeploymentRepository(db)
                        .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
                var key = new SourceTableKey(ProcessSecurityAuthority.TENANT,
                        new SchemaTableName("db", "docs"));
                var serving = new JdbcPaimonServingCatalog(
                        db, catalog.deployment());
                var selected = serving.select(key, java.util.OptionalLong.empty()).orElseThrow().publication();
                long snapshot = selected.snapshot();
                assertThat(snapshot).isPositive();
                // The published owner, not a local directory or a same-name catalog, proves the S3 fixture.
                assertThat(selected.root().scope().tableRoot()).startsWith("s3://");
                publishAndReadTensors(processes, source, snapshot, new TensorReadOwner("PAIMON", selected.fingerprint(), sourceProof));
                assertThat(serving.select(key, java.util.OptionalLong.empty()).orElseThrow()
                        .publication().snapshot()).isGreaterThan(snapshot);
                assertThat(scalar(processes, "SELECT COUNT(*) FROM " + source)).isEqualTo(4);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon Tensor Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void seedTensorRows(IndependentLocalProcesses processes, String source) throws Exception {
        processes.command("INSERT INTO " + source
                + " VALUES (1, X'000000003f800000c020000040500000', X'', ARRAY[1,4]),"
                + " (2, CAST(NULL AS VARBINARY), CAST(NULL AS VARBINARY), CAST(NULL AS ARRAY(INTEGER))),"
                + " (3, X'41100000000000004100000040e00000', X'', ARRAY[4,1])", FLIGHT);
    }

    /** Three original retained rows, in independent append work units rather than one tiny source file. */
    private static void seedPartitionedTensorRows(IndependentLocalProcesses processes, String source) throws Exception {
        for (String value : List.of("(1, X'000000003f800000c020000040500000', X'', ARRAY[1,4])",
                "(2, CAST(NULL AS VARBINARY), CAST(NULL AS VARBINARY), CAST(NULL AS ARRAY(INTEGER)))",
                "(3, X'41100000000000004100000040e00000', X'', ARRAY[4,1])")) {
            processes.command("INSERT INTO " + source + " VALUES " + value, FLIGHT);
        }
    }

    private static void publishAndReadTensors(IndependentLocalProcesses processes, String source, long snapshot)
            throws Exception {
        publishAndReadTensors(processes, source, snapshot, null);
    }

    private record TensorReadOwner(String format, String originalIdentity, S3TensorSourceWorkerProof sourceProof) {}

    private static void publishAndReadTensors(IndependentLocalProcesses processes, String source, long snapshot,
            TensorReadOwner remoteOwner) throws Exception {
        processes.command("INSERT INTO " + source
                + " VALUES (4, X'3f8000003f8000003f8000003f800000', X'', ARRAY[2,2])", FLIGHT);

        var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(source, Long.toString(snapshot)),
                "source_query", "SELECT id, tensor, empty_tensor, tensor AS variable_tensor, tensor_shape FROM "
                        + source,
                "schema", Map.of("id", "BIGINT", "tensor", "VARBINARY", "empty_tensor", "VARBINARY",
                        "variable_tensor", "VARBINARY", "tensor_shape", "ARRAY(INTEGER)"),
                "lineage", List.of(source), "retention_until_epoch_ms",
                Instant.now().plus(Duration.ofMinutes(remoteOwner == null ? 4 : 15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT",
                "variable_tensor_columns", Map.of("variable_tensor",
                        Map.of("shape_column", "tensor_shape", "dtype", "float32",
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm")),
                "tensor_columns", Map.of(
                        "tensor", Map.of("dtype", "float32", "shape", List.of(2, 2),
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm"),
                        "empty_tensor", Map.of("dtype", "uint8", "shape", List.of(0),
                                "axes", List.of("points"), "byte_order", "little", "unit", "1"))));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
        var metadata = new Api(processes).get(API);
        assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
        assertThat(metadata.path("tensorColumns").size()).isEqualTo(2);
        assertThat(metadata.path("variableTensorColumns").size()).isEqualTo(1);
        String manifest = metadata.path("manifestSha256").asText();
        assertThat(manifest).matches("[0-9a-f]{64}");
        if (remoteOwner != null) {
            var original = observeTensorSource(processes, source, snapshot, remoteOwner, manifest);
            verifyRemoteTensorReopen(processes, source, snapshot, remoteOwner, manifest, original);
        } else {
            processes.verifyInstalledFixedTensorClient(manifest, source, Long.toString(snapshot));
        }
        processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
        if (remoteOwner != null) {
            var closed = JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", manifest));
            assertThat(new Api(processes).request("POST", API + "/open-snapshot", closed).statusCode())
                    .isEqualTo(409);
        }
    }

    private static void verifyRemoteTensorReopen(IndependentLocalProcesses processes, String source, long snapshot,
            TensorReadOwner owner, String manifest, S3TensorSourceWorkerProof.Observation original) throws Exception {
        requireOriginalTensorHold(processes, source, snapshot, owner);
        String otherManifest = (manifest.startsWith("0") ? "1" : "0").repeat(64);
        var request = JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", otherManifest));
        assertThat(new Api(processes).request("POST", API + "/open-snapshot", request).statusCode())
                .isEqualTo(409);
        assertThat(metadataScalar(processes, """
                SELECT COUNT(*) FROM training_dataset_read_leases
                WHERE manifest_sha256=? AND catalog_name='spec_catalog' AND schema_name='default'
                    AND dataset_name='reference_dataset' AND version=1
                """, otherManifest)).isZero();

        // All three versioned fixtures already have two original Workers. The Iceberg
        // fixture has a signed SDK write deployment bound to those exact incarnations.
        long originalCoordinator = processes.coordinatorPid();
        long originalFirstWorker = processes.pid("local-worker-1");
        long originalSecondWorker = processes.pid("local-worker-2");
        if (owner.format().equals("ICEBERG")) {
            processes.restartOrdinaryReadersAfterIcebergWrite();
        } else {
            processes.restartQueryCoordinator();
            processes.startSecondWorker();
        }
        assertThat(processes.coordinatorPid()).isNotEqualTo(originalCoordinator);
        assertThat(processes.pid("local-worker-1")).isNotEqualTo(originalFirstWorker);
        assertThat(processes.pid("local-worker-2")).isNotEqualTo(originalSecondWorker);
        var reopened = new Api(processes).get(API);
        assertThat(reopened.path("state").asText()).isEqualTo("PUBLISHED");
        assertThat(reopened.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(reopened.path("sourceVersions").size()).isOne();
        assertThat(reopened.path("sourceVersions").get(0).path("sourceId").asText()).isEqualTo(source);
        assertThat(reopened.path("sourceVersions").get(0).path("snapshot").asText())
                .isEqualTo(Long.toString(snapshot));
        assertThat(reopened.path("sourceVersions").get(0).path("format").asText()).isEqualTo(owner.format());
        requireOriginalTensorHold(processes, source, snapshot, owner);
        var successor = observeTensorSource(processes, source, snapshot, owner, manifest);
        assertThat(successor.splits()).containsExactlyInAnyOrderElementsOf(original.splits());
        assertThat(successor.identities()).allSatisfy((worker, identity) -> {
            assertThat(identity.getAdmissionDomainId()).isEqualTo(original.identities().get(worker).getAdmissionDomainId());
            assertThat(identity.getIncarnationId()).isNotEqualTo(original.identities().get(worker).getIncarnationId());
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static S3TensorSourceWorkerProof.Observation observeTensorSource(IndependentLocalProcesses processes,
            String source, long snapshot, TensorReadOwner owner, String manifest) throws Exception {
        var baseline = owner.sourceProof().begin();
        String read = processes.verifyInstalledFixedTensorSourceProof(manifest, source, Long.toString(snapshot));
        var observed = new java.util.concurrent.atomic.AtomicReference<S3TensorSourceWorkerProof.Observation>();
        await("exact original source split tasks complete on both registered Native processes")
                .atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                        observed.set(owner.sourceProof().observe(processes, read, source, Long.toString(snapshot), baseline)));
        return observed.get();
    }

    private static void requireOriginalTensorHold(IndependentLocalProcesses processes, String source, long snapshot,
            TensorReadOwner owner) throws Exception {
        if (owner.format().equals("PAIMON")) {
            assertThat(IndependentPaimonDatasetSnapshotE2ETest.activeOwners(
                    processes.metadataDataSource(), owner.originalIdentity())).isOne();
        } else {
            assertThat(activeHolds(processes, source, snapshot, owner.originalIdentity())).isPositive();
        }
    }

    private static void verifySnapshot(Sources sources) throws Exception {
        boolean lance = sources == Sources.LANCE;
        boolean joined = sources == Sources.ICEBERG_JOIN;
        String source = (lance ? "dataset_lance" : "spec_catalog") + ".default.reference_source";
        try (var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.startCoordinatorAndFirstWorker();
                // The default local artifact root is distinct from this source
                // warehouse: the snapshot strategy must not require artifact scope.
                processes.createSourceCatalog();
                if (lance) {
                    processes.command("CREATE CATALOG dataset_lance WITH ('connector'='lance','warehouse'='"
                            + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')", FLIGHT);
                    processes.command("CREATE SCHEMA IF NOT EXISTS dataset_lance.default", FLIGHT);
                }
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                processes.command("CREATE TABLE " + source + " (id BIGINT, score BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + source + " VALUES (1, 14), (7, 28), (9, 35)", FLIGHT);
                String incarnation = lance ? lanceIncarnation(processes) : "";
                long snapshot = lance ? metadataScalar(processes, "SELECT visible_version FROM managed_source_heads "
                        + "WHERE table_id=?", incarnation)
                        : scalar(processes, "SELECT snapshot_id FROM " + source + "$refs WHERE name='main'");
                assertThat(snapshot).isPositive();
                var snapshots = new java.util.TreeMap<String, String>();
                snapshots.put(source, Long.toString(snapshot));
                String query = "SELECT id, score FROM " + source + " WHERE score >= 28";
                String secondary = "spec_catalog.default.reference_labels";
                long secondarySnapshot = 0;
                if (joined) {
                    processes.command("CREATE TABLE " + secondary + " (id BIGINT, score BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + secondary + " VALUES (7, 28), (9, 35), (11, 56)", FLIGHT);
                    secondarySnapshot = scalar(processes, "SELECT snapshot_id FROM " + secondary + "$refs WHERE name='main'");
                    snapshots.put(secondary, Long.toString(secondarySnapshot));
                    query = "SELECT a.id AS id, b.score AS score FROM " + source + " a JOIN " + secondary
                            + " b ON a.id=b.id";
                }
                processes.command("INSERT INTO " + source + " VALUES (11, 56)", FLIGHT);
                Instant retention = Instant.now().plus(Duration.ofMinutes(3));
                String definition = JsonMapperFactory.shared().writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of(
                        "source_snapshots", snapshots, "source_query", query,
                        "schema", Map.of("id", "BIGINT", "score", "BIGINT"), "lineage", List.copyOf(snapshots.keySet()),
                        "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "SNAPSHOT")));
                processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                        + definition.replace("'", "''") + "'", FLIGHT);
                processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
                if (joined) {
                    processes.command("INSERT INTO " + secondary + " VALUES (1, 14)", FLIGHT);
                    assertThat(activeHolds(processes, secondary, secondarySnapshot, "")).isPositive();
                }
                var api = new Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
                assertThat(metadata.path("readStrategy").asText()).isEqualTo("SNAPSHOT");
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                for (String absent : List.of("jobId", "generation", "splitRowCounts", "orderVersion", "epoch")) {
                    assertThat(metadata.path(absent).isNull() || metadata.path(absent).isMissingNode()).isTrue();
                }
                assertThat(metadata.path("manifestSha256").asText()).matches("[0-9a-f]{64}");
                assertThat(activeHolds(processes, source, snapshot, incarnation)).isPositive();

                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                var opened = api.json("POST", API + "/open-snapshot", request);
                assertThat(opened.path("manifestSha256")).isEqualTo(metadata.path("manifestSha256"));
                String readId = opened.path("readId").asText();
                var endpoint = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"),
                        ResultEndpoint.class);
                assertThat(endpoint.protocol()).isEqualTo(FLIGHT.value());
                var result = new ArrayList<Long>();
                try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                     var stream = client.openResult(endpoint, opened.path("admissionDeadlineEpochMs").asLong())) {
                    assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id", "score");
                    while (stream.next()) {
                        result.add(((Number) stream.value(0)).longValue());
                    }
                }
                // A normal snapshot query promises the exact selected data, not a global ordering.
                assertThat(result).containsExactlyInAnyOrder(7L, 9L);
                await("ordinary snapshot query terminal success").atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
                assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                        .isEqualTo(204);
                await("whole ordinary execution retires").atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                        assertThat(readState(processes, readId)).isEqualTo("DRAINED"));
                if (lance) {
                    processes.command("DROP TABLE " + source, FLIGHT);
                    processes.command("CREATE TABLE " + source + " (id BIGINT, score BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + source + " VALUES (999, 999)", FLIGHT);
                    assertThat(lanceIncarnation(processes)).isNotEqualTo(incarnation);
                    assertThat(api.request("POST", API + "/open-snapshot", request).statusCode())
                            .isBetween(400, 599);
                    assertThat(activeHolds(processes, source, snapshot, incarnation)).isEqualTo(1);
                }
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                assertThat(api.request("POST", API + "/open-snapshot", request).statusCode()).isEqualTo(409);
                await("logical source retention and release").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(4)).untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention);
                assertThat(activeHolds(processes, source, snapshot, incarnation)).isZero();
                if (joined) {
                    assertThat(activeHolds(processes, secondary, secondarySnapshot, "")).isZero();
                }
                if (lance) {
                    assertThat(metadataScalar(processes, "SELECT COUNT(*) FROM managed_source_retained_snapshot_pins "
                            + "WHERE table_id=? AND released_at IS NOT NULL", incarnation)).isEqualTo(1);
                    assertThat(scalar(processes, "SELECT id FROM " + source)).isEqualTo(999);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Dataset snapshot E2E diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String lanceIncarnation(IndependentLocalProcesses processes) throws Exception {
        try (var c = processes.metadataDataSource().getConnection(); var query = c.createStatement();
             var rows = query.executeQuery("SELECT table_id FROM managed_source_heads"
                     + " WHERE catalog_name='dataset_lance'"
                     + " AND schema_name='default' AND table_name='reference_source'")) {
            assertThat(rows.next()).isTrue();
            String id = rows.getString(1);
            assertThat(rows.next()).isFalse();
            return id;
        }
    }

    private static long activeHolds(IndependentLocalProcesses processes, String source, long snapshot,
            String incarnation) throws Exception {
        if (!incarnation.isEmpty()) {
            return metadataScalar(processes, "SELECT COUNT(*) FROM managed_source_retained_snapshot_pins "
                    + "WHERE published_version=" + snapshot + " AND released_at IS NULL AND table_id=?", incarnation);
        }
        return scalar(processes, "SELECT COUNT(*) FROM " + source + "$refs WHERE type='TAG' AND snapshot_id="
                + snapshot);
    }

    private static long metadataScalar(IndependentLocalProcesses processes, String sql, String incarnation)
            throws Exception {
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement(sql)) {
            query.setString(1, incarnation);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                long value = rows.getLong(1);
                assertThat(rows.next()).isFalse();
                return value;
            }
        }
    }

    private static long scalar(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            long value = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            return value;
        }
    }

    private static String readState(IndependentLocalProcesses processes, String queryId) throws Exception {
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
            query.setString(1, queryId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getString(1);
            }
        }
    }

    static final class Api {
        private final IndependentLocalProcesses processes;
        private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        Api(IndependentLocalProcesses processes) { this.processes = processes; }

        HttpResponse<String> request(String method, String path, JsonNode body) throws Exception {
            var auth = ClientAuthentication.basic(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + processes.coordinatorPort() + path))
                    .timeout(Duration.ofSeconds(90)).header("Authorization", auth.authorizationHeader())
                    .header("Accept", "application/json");
            if (body != null) request.header("Content-Type", "application/json");
            return http.send(request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(JsonMapperFactory.shared().writeValueAsString(body))).build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        JsonNode get(String path) throws Exception { return json("GET", path, null); }

        JsonNode json(String method, String path, JsonNode body) throws Exception {
            var response = request(method, path, body);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            return JsonMapperFactory.shared().readTree(response.body());
        }
    }
}
