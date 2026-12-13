package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN;

/** Independent real managed Lance SDK, versioned S3-compatible storage, Native Worker and Flight qualification. */
@E2ETest
class IndependentLancePartitionDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String CATALOG = "lance_physical";
    private static final String SOURCE = CATALOG + ".default.records";
    private static final String DATASET = "spec_catalog.default.partition_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/partition_dataset/versions/1";
    private static final String MEMBER = API + "/qualification/physical-member";
    private static final String PAGE = API + "/qualification/physical-page";
    private static final List<String> FULL_COLUMNS = List.of("payload", "id", "score");
    private static final List<String> SELECTED_COLUMNS = List.of("id");

    @Test
    void retainedManifestPartitionPagesReplayAndDrainAcrossIndependentProcesses() throws Exception {
        var firstTarget = new AtomicReference<URI>();
        var secondTarget = new AtomicReference<URI>();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var firstWorker = new ProcessWorkerHttpRelay(firstTarget::get);
             var secondWorker = new ProcessWorkerHttpRelay(secondTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var relays = List.of(firstWorker, secondWorker);
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enablePhysicalDatasetQualification();
                var observeReads = new java.util.concurrent.atomic.AtomicBoolean();
                processes.reports().mapWorkerHttpPorts(worker -> {
                    if (!observeReads.get()) return worker.httpPort();
                    boolean initial = worker.workerId().equals("local-worker-1");
                    (initial ? firstTarget : secondTarget).set(
                            URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                    return (initial ? firstWorker : secondWorker).port();
                });
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (4, 40, 400), (5, 50, 500), (6, -1, 600)", FLIGHT);
                long snapshot = acceptedVersion(processes.metadataDataSource());
                assertThat(snapshot).isPositive();
                processes.command("INSERT INTO " + SOURCE + " VALUES (99, 990, 9900)", FLIGHT);
                observeReads.set(true);
                processes.restartWorker("local-worker-1");
                publish(processes, snapshot);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                String manifest = metadata.path("manifestSha256").asText();
                var initial = IndependentPhysicalDatasetE2ETest.discover(api, MEMBER, manifest, null);
                var baseline = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, initial, 1, FULL_COLUMNS, true);
                var projected = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, initial, 1, SELECTED_COLUMNS, true);
                var first = projected.checkpoint();
                var initialRows = projected.ids();
                assertThat(initialRows).hasSize(1);
                assertThat(first.exhausted()).isFalse();
                assertThat(first).isEqualTo(baseline.checkpoint());
                long id = initialRows.get(0);
                assertThat(baseline.rows()).containsExactly(List.of(id * 100, id, id * 10));
                var fullTask = observedPartition(relays, baseline.readId(),
                        List.of("id", "score", "payload", PHYSICAL_ROW_POSITION_COLUMN));
                var projectedTask = observedPartition(relays, projected.readId(),
                        List.of("id", "score", PHYSICAL_ROW_POSITION_COLUMN));
                assertSamePartition(fullTask, projectedTask);
                // A transport close is separate from the application's confirmed cursor.
                closeUnconsumed(processes, api, manifest, initial);
                processes.restartQueryCoordinator();
                processes.startSecondWorker();
                var reopened = new IndependentDatasetSnapshotE2ETest.Api(processes);
                // The independently started second Worker must reopen the exact retained source alone.
                processes.stopAndRestartFirstWorker(() -> {
                    assertThat(IndependentPhysicalDatasetE2ETest.discover(reopened, MEMBER, manifest, null))
                            .isEqualTo(initial);
                    var replay = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                            processes, reopened, PAGE, manifest, initial, 1, SELECTED_COLUMNS, true);
                    assertThat(replay.checkpoint()).isEqualTo(first);
                    assertThat(replay.ids()).isEqualTo(initialRows);
                    assertSamePartition(projectedTask, observedPartition(relays, replay.readId(),
                            List.of("id", "score", PHYSICAL_ROW_POSITION_COLUMN)));
                    var rows = new ArrayList<>(initialRows);
                    drainRemaining(processes, reopened, manifest, first, rows);
                    assertThat(rows).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
                    assertThat(reopened.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                });
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance partition diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void publishedAlterPreservesHistoryAndAllocatesBeyondDroppedFields(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100)", FLIGHT);
                long before = acceptedVersion(processes.metadataDataSource());
                assertThat(before).isPositive();
                processes.command("ALTER TABLE " + SOURCE + " RENAME COLUMN score TO points", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 1);
                processes.command("ALTER TABLE " + SOURCE + " DROP COLUMN payload", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 2);
                processes.command("ALTER TABLE " + SOURCE + " ADD COLUMN quality BIGINT", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 3);
                // Re-enrollment replaces the Coordinator JVM while retaining the same admitted Workers.
                processes.enrollOrdinaryWorkers();
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 3);
                processes.command("INSERT INTO " + SOURCE + " VALUES (2, 22, 202)", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 4);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verify(processes.metadataDataSource(), CATALOG, before, s3, oracle);
                }
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var rows = sql.executeQuery("SELECT id, points, quality FROM " + SOURCE + " ORDER BY id")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(1);
                        assertThat(rows.getLong(2)).isEqualTo(10);
                        assertThat(rows.getObject(3)).isNull();
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(2);
                        assertThat(rows.getLong(2)).isEqualTo(22);
                        assertThat(rows.getLong(3)).isEqualTo(202);
                        assertThat(rows.next()).isFalse();
                    }
                    try (var rows = sql.executeQuery("SELECT score, payload FROM " + SOURCE
                            + " FOR VERSION AS OF " + before)) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(10);
                        assertThat(rows.getLong(2)).isEqualTo(100);
                        assertThat(rows.next()).isFalse();
                    }
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance ALTER diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void stableDeleteRetainsHistoricalRowsAcrossRepeatedMutations(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (101, 10, 1), (205, 20, 2), (303, 20, 3), (409, 40, 4)", FLIGHT);
                var db = processes.metadataDataSource();
                long before = acceptedVersion(db);
                processes.command("DELETE FROM " + SOURCE + " WHERE score = 20", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                requireKeys(processes, "", 101L, 409L);
                processes.command("DELETE FROM " + SOURCE + " WHERE score = 20", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                processes.command("DELETE FROM " + SOURCE + " WHERE id = 101", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 2);
                requireKeys(processes, "", 409L);
                processes.command("DELETE FROM " + SOURCE, FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 3);
                requireKeys(processes, "");
                requireKeys(processes, " FOR VERSION AS OF " + before, 101L, 205L, 303L, 409L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 1), 101L, 409L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (551, 50, 5), (602, 60, 6)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 4);
                requireKeys(processes, "", 551L, 602L);
                processes.command("DELETE FROM " + SOURCE + " WHERE id = 602", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 5);
                processes.command("INSERT INTO " + SOURCE + " VALUES (703, 70, 7)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 6);
                requireKeys(processes, "", 551L, 703L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (804, 80, 8)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 7);
                requireKeys(processes, "", 551L, 703L, 804L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 3));
                requireKeys(processes, " FOR VERSION AS OF " + (before + 5), 551L);
                var rejected = processes.executeSql("UPDATE " + SOURCE + " SET score = 99 WHERE id = 551", FLIGHT);
                assertThat(rejected.exitCode()).isNotZero();
                assertThat(processes.coordinatorLog())
                        .contains("A whole-table write cannot preserve stable row identity");
                assertThat(acceptedVersion(db)).isEqualTo(before + 7);
                processes.command("INSERT OVERWRITE " + SOURCE + " VALUES (101, 90, 9)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 8);
                requireKeys(processes, "", 101L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1001, 100, 10)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 9);
                requireKeys(processes, "", 101L, 1001L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 7), 551L, 703L, 804L);
                requireKeys(processes, " FOR VERSION AS OF " + before, 101L, 205L, 303L, 409L);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verifyDeletion(db, CATALOG, before, s3, oracle);
                }
                await().atMost(Duration.ofSeconds(10)).until(() -> processes.coordinatorLogged(
                        "event=maintenance_cycle_finished table=" + SOURCE + " priority=INTERVAL outcome=SKIPPED"));
                assertThat(processes.coordinatorLog()).doesNotContain("event=maintenance_failed table=" + SOURCE);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance DELETE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void requireKeys(IndependentLocalProcesses processes, String version, Long... expected)
            throws Exception {
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var result = sql.executeQuery("SELECT id FROM " + SOURCE + version)) {
            var keys = new ArrayList<Long>();
            while (result.next()) keys.add(result.getLong(1));
            assertThat(keys).containsExactlyInAnyOrder(expected);
        }
    }

    private static URI versionedBucket(org.testcontainers.containers.GenericContainer<?> objects) {
        objects.start();
        var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(9000));
        try (var s3 = client(endpoint)) {
            s3.createBucket(r -> r.bucket("fixture-bucket"));
            s3.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                    v.status(BucketVersioningStatus.ENABLED)));
        }
        return endpoint;
    }

    private static S3Client client(URI endpoint) {
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
        return S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(credentials).build();
    }

    private static void createLanceTable(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        processes.createSourceCatalog();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance',"
                + "'warehouse'='s3://fixture-bucket/warehouse',"
                + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", FLIGHT);
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
    }

    private static long acceptedVersion(DataSource db) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT visible_version FROM managed_source_heads
                WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                """)) {
            query.setString(1, CATALOG);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                long snapshot = rows.getLong(1);
                assertThat(rows.next()).isFalse();
                return snapshot;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, long snapshot) throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                "source_query", "SELECT payload, id, score FROM " + SOURCE + " WHERE score >= 0",
                "schema", Map.of("payload", "BIGINT", "id", "BIGINT", "score", "BIGINT"),
                "lineage", List.of(SOURCE),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
    }

    private static void closeUnconsumed(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint checkpoint) throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                .put("checkpointToken", checkpoint.token()).put("maxRows", 2);
        var receipt = api.json("POST", PAGE, request);
        String readId = receipt.path("read").path("readId").asText();
        assertThat(readId).isNotBlank();
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        await("unconsumed Native partition endpoint closes and drains").atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(IndependentPaimonDatasetSnapshotE2ETest.readState(
                        processes.metadataDataSource(), ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
    }

    /** Read the actual ordinary task admitted over the passive test relay; never invent SDK requirements. */
    private static DataSplit observedPartition(List<ProcessWorkerHttpRelay> relays, String readId,
            List<String> projection) throws Exception {
        var splits = new ArrayList<DataSplit>();
        for (var relay : relays) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                if (!task.getAttempt().getQueryOrJobId().equals(readId)) continue;
                var response = transfer.response().get();
                assertThat(response).isNotNull();
                assertThat(response.statusCode()).isEqualTo(200);
                var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan().toByteArray());
                var fields = NativeDatasetReadPlanCodec.physicalProjection(plan);
                assertThat(task.getSplitsList()).singleElement().satisfies(split -> {
                    assertThat(split.getSourceId()).isEqualTo(SOURCE);
                    var physicalFields = fields.requireSplit(split);
                    assertThat(physicalFields).containsExactlyInAnyOrderElementsOf(projection);
                    assertThat(split.getFileDetail().getScanPartition().getExactReadReceipts()
                            .getPhysicalProjectionList()).containsExactlyElementsOf(physicalFields);
                    splits.add(split);
                });
            }
        }
        assertThat(splits).hasSize(1);
        return splits.get(0);
    }

    private static void assertSamePartition(DataSplit full, DataSplit selected) {
        assertThat(selected.getDataObjectId()).isEqualTo(full.getDataObjectId());
        assertThat(selected.getSourceSnapshot()).isEqualTo(full.getSourceSnapshot());
        var original = full.getFileDetail().getScanPartition();
        var narrowed = selected.getFileDetail().getScanPartition();
        assertThat(narrowed.getAcceptedSnapshot()).isEqualTo(original.getAcceptedSnapshot());
        assertThat(narrowed.getPhysicalRows()).isEqualTo(original.getPhysicalRows());
        assertThat(narrowed.getPartitionId()).isEqualTo(original.getPartitionId());
        var fullReceipts = NativeDatasetReadReceiptCodec.decodeOriginalSelection(original);
        var selectedReceipts = NativeDatasetReadReceiptCodec.decodeOriginalSelection(narrowed);
        assertThat(selectedReceipts.manifest()).isEqualTo(fullReceipts.manifest());
    }

    private static void drainRemaining(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint cursor, List<Long> rows) throws Exception {
        // A full last page is not completion; use member EOF then the manifest successor.
        for (int step = 0; step < 32; step++) {
            if (!cursor.exhausted()) {
                var page = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, cursor, 2, SELECTED_COLUMNS, true);
                cursor = page.checkpoint();
                rows.addAll(page.ids());
            }
            if (!cursor.exhausted()) continue;
            var next = api.json("POST", MEMBER, JsonMapperFactory.shared().createObjectNode()
                    .put("manifestSha256", manifest).put("checkpointToken", cursor.token()));
            assertThat(next.path("planSha256").asText()).isEqualTo(cursor.planSha256());
            if (next.path("complete").asBoolean()) {
                assertThat(next.path("checkpointToken").isNull()).isTrue();
                return;
            }
            var nextCursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(next.path("checkpointToken").asText());
            assertThat(nextCursor.memberId()).isNotEqualTo(cursor.memberId());
            assertThat(nextCursor.confirmedPosition()).isEqualTo(-1);
            cursor = nextCursor;
        }
        throw new AssertionError("Retained partition iteration did not reach EOF");
    }
}
