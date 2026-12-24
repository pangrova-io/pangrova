package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.testing.integration.catalog.DatasetProducerConsistencyFixture;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual ordinary typed HASH execution, with a test-only signed admission fixture. */
@E2ETest
class IndependentTypedShuffleDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String WHOLE_SOURCE = "lake.db.docs";
    private static final String PARTITION_SOURCE = "lance_physical.default.records";

    private static final int S3_PORT = 9000;
    private static final Duration RETENTION = Duration.ofMinutes(15);
    private static final Duration EXPORT_TIMEOUT = Duration.ofSeconds(60);
    private static final int HTTP_OK = 200;
    private static final int SECOND_LANCE_VECTOR_START = 11;

    @TempDir Path drafts;

    @ResourceLock("pangrova-shuffle-acceptance-aws-properties")
    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void storedVectorsFromRetainedIcebergAndLanceUsePublicHashMaterialization() throws Exception {
        var firstTarget = new AtomicReference<URI>();
        var secondTarget = new AtomicReference<URI>();
        try (var objects = MinioContainer.create().withExposedPorts(S3_PORT)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var firstWorker = new ProcessWorkerHttpRelay(firstTarget::get);
             var secondWorker = new ProcessWorkerHttpRelay(secondTarget::get);
             var processes = IndependentLocalProcesses.indexedRemoteShuffle()) {
            objects.start();
            var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(S3_PORT));
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
            try (var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(credentials).build()) {
                s3.createBucket(r -> r.bucket("fixture-bucket"));
                s3.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
            }
            processes.allowCatalog("lake", "db");
            processes.allowCatalog("lance_physical", "default");
            processes.configureScalarArtifacts("s3://fixture-bucket/warehouse/dataset-artifacts");
            processes.reports().mapWorkerHttpPorts(worker -> {
                boolean initial = worker.workerId().equals("local-worker-1");
                (initial ? firstTarget : secondTarget).set(
                        URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                return (initial ? firstWorker : secondWorker).port();
            });
            processes.enableOrdinaryWriteReceipts();
            processes.startCoordinatorAndFirstWorker();
            processes.enrollOrdinaryWorkers();
            processes.createSourceCatalog();
            var db = processes.metadataDataSource();
            var snapshots = publishStoredVectorSources(processes, db, endpoint);
            processes.startSecondWorker();
            processes.enrollOrdinaryWorkers();

            // Candidate-only fixture signatures exercise admission, not external production qualification.
            var reports = new java.util.EnumMap<TrustedReleaseRole, Path>(TrustedReleaseRole.class);
            for (var role : List.of(TrustedReleaseRole.DATASET_TERMINAL_EXPORT,
                    TrustedReleaseRole.DATASET_COMPUTE_EXPORT, TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED,
                    TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED)) {
                reports.put(role, Files.writeString(drafts.resolve(role.name() + ".json"),
                        JsonMapperFactory.shared().writeValueAsString(Map.of(
                                "fixture", "candidate-only", "role", role.name(), "snapshots", snapshots))));
            }
            processes.restartWithTypedShuffleFixture(reports);
            var status = publishStoredVectorJoin(processes, snapshots);
            assertTypedShuffleAttempts(processes, status, snapshots, List.of(firstWorker, secondWorker));
            assertThat(processes.reports().forwardingFailures()).isEmpty();
        }
    }

    private static Map<String, String> publishStoredVectorSources(
            IndependentLocalProcesses processes, DataSource db, URI endpoint) throws Exception {
        String database;
        String schema;
        try (var connection = db.getConnection()) {
            database = connection.getMetaData().getURL().split("\\?", 2)[0];
            schema = connection.getSchema();
        }
        processes.command("CREATE CATALOG lake WITH ('connector'='iceberg','type'='jdbc','uri'='"
                + database.replace("'", "''") + "','jdbc.user'='pangrova','jdbc.password'='pangrova_test',"
                + "'jdbc.schema-version'='V1','jdbc.currentSchema'='" + schema + "',"
                + IndependentMixedPhysicalDatasetE2ETest.storage("warehouse", endpoint) + ")", FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", FLIGHT);
        processes.command("CREATE TABLE " + WHOLE_SOURCE + " (id BIGINT, va VECTOR(3))", FLIGHT);
        processes.command("INSERT INTO " + WHOLE_SOURCE
                + " VALUES (1, CAST(ARRAY[1.0,2.0,3.0] AS ARRAY(FLOAT)))", FLIGHT);
        // Separate accepted writes preserve two physical source work units for the original HASH planner.
        processes.command("INSERT INTO " + WHOLE_SOURCE
                + " VALUES (2, CAST(ARRAY[4.0,5.0,6.0] AS ARRAY(FLOAT)))", FLIGHT);
        long iceberg;
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT snapshot_id FROM lake.db.docs$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            iceberg = rows.getLong(1);
            assertThat(rows.next()).isFalse();
        }
        processes.command("CREATE CATALOG lance_physical WITH ('connector'='lance',"
                + IndependentMixedPhysicalDatasetE2ETest.storage("lance", endpoint) + ")", FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS lance_physical.default", FLIGHT);
        processes.command("CREATE TABLE " + PARTITION_SOURCE + " (id BIGINT, vb VECTOR(4))", FLIGHT);
        processes.command("INSERT INTO " + PARTITION_SOURCE
                + " VALUES (1, CAST(ARRAY[7.0,8.0,9.0,10.0] AS ARRAY(FLOAT)))", FLIGHT);
        processes.command("INSERT INTO " + PARTITION_SOURCE
                + " VALUES (2, CAST(ARRAY[11.0,12.0,13.0,14.0] AS ARRAY(FLOAT)))", FLIGHT);
        long lance = IndependentMixedPhysicalDatasetE2ETest.acceptedLanceVersion(db);
        processes.command("INSERT INTO " + WHOLE_SOURCE
                + " VALUES (999, CAST(ARRAY[0.0,0.0,0.0] AS ARRAY(FLOAT)))", FLIGHT);
        processes.command("INSERT INTO " + PARTITION_SOURCE
                + " VALUES (999, CAST(ARRAY[0.0,0.0,0.0,0.0] AS ARRAY(FLOAT)))", FLIGHT);
        assertThat(IndependentMixedPhysicalDatasetE2ETest.acceptedLanceVersion(db)).isGreaterThan(lance);
        return Map.of(WHOLE_SOURCE, Long.toString(iceberg), PARTITION_SOURCE, Long.toString(lance));
    }

    private static DatasetVersionStatus publishStoredVectorJoin(IndependentLocalProcesses processes,
            Map<String, String> snapshots) throws Exception {
        String name = "lake.db.stored_vector_hash_dataset";
        String query = "SELECT a.id AS id, a.va AS va, b.vb AS vb FROM " + WHOLE_SOURCE
                + " a JOIN " + PARTITION_SOURCE + " b ON a.id=b.id";
        String definition = JsonMapperFactory.shared().writeValueAsString(
                DatasetProducerConsistencyFixture.attest(Map.of("source_snapshots", snapshots, "source_query", query,
                        "schema", Map.of("id", "BIGINT", "va", "VECTOR(3)", "vb", "VECTOR(4)"),
                        "lineage", List.of(WHOLE_SOURCE, PARTITION_SOURCE),
                        "retention_until_epoch_ms", Instant.now().plus(RETENTION).toEpochMilli(),
                        "read_strategy", "MATERIALIZED")));
        processes.query("CREATE TRAINING DATASET " + name + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + name + " PUBLISH VERSION 1", FLIGHT);
        var id = new DatasetVersionId("lake", "db", "stored_vector_hash_dataset", 1);
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            org.awaitility.Awaitility.await("public typed HASH export").atMost(Duration.ofMinutes(2))
                    .until(() -> datasets.versionStatus(id).state() == DatasetVersionState.PUBLISHED);
            var status = datasets.versionStatus(id);
            assertThat(status.rowCount()).isEqualTo(2L);
            assertThat(status.sourceVersions()).hasSize(2).allSatisfy(source ->
                    assertThat(snapshots).containsEntry(source.sourceId(), source.snapshot()));
            var bytes = new java.io.ByteArrayOutputStream();
            assertThat(datasets.exportLogicalRangeArrowIpc(new DatasetRangeRequest(status, 0, 2,
                    List.of("id", "va", "vb")), java.nio.channels.Channels.newChannel(bytes),
                    EXPORT_TIMEOUT)).isEqualTo(2L);
            assertStoredVectorRows(bytes.toByteArray());
            return status;
        }
    }

    private static void assertStoredVectorRows(byte[] bytes) throws Exception {
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
                var arrow = new ArrowStreamReader(new java.io.ByteArrayInputStream(bytes), allocator)) {
            var schema = arrow.getVectorSchemaRoot().getSchema();
            assertThat(schema.getFields()).extracting(field -> field.getName()).containsExactly("id", "va", "vb");
            for (var vector : Map.of("va", 3, "vb", 4).entrySet()) {
                var field = schema.findField(vector.getKey());
                assertThat(field.getMetadata()).containsEntry("ARROW:extension:name", "pangrova.vector")
                        .containsEntry("ARROW:extension:metadata", vector.getValue().toString());
                assertThat(field.getChildren()).singleElement().satisfies(child ->
                        assertThat(child.getType()).isEqualTo(new ArrowType.FloatingPoint(
                                org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE)));
            }
            var observed = new java.util.HashSet<Long>();
            while (arrow.loadNextBatch()) {
                var root = arrow.getVectorSchemaRoot();
                for (int i = 0; i < root.getRowCount(); i++) {
                    long id = ((Number) root.getVector("id").getObject(i)).longValue();
                    assertThat(id).isIn(1L, 2L);
                    assertThat(observed.add(id)).isTrue();
                    assertVectorValues(root.getVector("va").getObject(i), id == 1 ? 1 : 4, 3);
                    assertVectorValues(root.getVector("vb").getObject(i), id == 1 ? 7 : SECOND_LANCE_VECTOR_START, 4);
                }
            }
            assertThat(observed).containsExactlyInAnyOrder(1L, 2L);
        }
    }

    private static void assertVectorValues(Object raw, int start, int dimensions) {
        var values = (List<?>) raw;
        assertThat(values).hasSize(dimensions);
        for (int i = 0; i < dimensions; i++) {
            assertThat(Float.floatToRawIntBits(((Number) values.get(i)).floatValue()))
                    .isEqualTo(Float.floatToRawIntBits(start + i));
        }
    }

    private static void assertTypedShuffleAttempts(IndependentLocalProcesses processes, DatasetVersionStatus status,
            Map<String, String> snapshots, List<ProcessWorkerHttpRelay> relays) throws Exception {
        String execution = new GenerationJobKey(ProcessSecurityAuthority.TENANT, status.jobId()).executionId();
        var reports = IndependentMixedPhysicalDatasetE2ETest.completedAttempts(
                processes.metadataDataSource(), status.jobId(), execution, new HashMap<>());
        var sources = new HashMap<String, String>();
        int terminal = 0;
        for (var relay : relays) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                if (!task.getAttempt().getQueryOrJobId().equals(execution)) continue;
                assertThat(reports.remove(task.getAttempt().getTaskId())).isEqualTo(task.getAttempt());
                assertThat(transfer.response().get().statusCode()).isEqualTo(HTTP_OK);
                if (task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT) {
                    assertThat(task.getSplitsCount()).isZero();
                    terminal++;
                } else {
                    assertThat(task.getTaskKind()).isEqualTo(TaskKind.TASK_KIND_SHUFFLE_WRITE);
                    assertThat(task.getExecutionOptions().getShuffle().getPartitionKeyIndicesCount()).isPositive();
                    for (var split : task.getSplitsList()) {
                        assertThat(snapshots).containsEntry(split.getSourceId(), split.getSourceSnapshot());
                        sources.put(split.getSourceId(), split.getSourceSnapshot());
                    }
                }
            }
        }
        assertThat(terminal).isEqualTo(1);
        assertThat(sources).isEqualTo(snapshots);
        assertThat(reports).isEmpty();
    }

}
