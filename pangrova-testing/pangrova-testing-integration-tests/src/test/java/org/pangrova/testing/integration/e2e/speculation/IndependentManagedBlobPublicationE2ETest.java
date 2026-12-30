package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetBlobWindow;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Independent packaged Coordinator, Native Workers, actual versioned S3 and managed source journal. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentManagedBlobPublicationE2ETest extends ContainerTestBase {
    private static final String BUCKET = "managed-blob-fixture";
    private static final String CATALOG = ManagedBlobQualificationMain.CATALOG;
    private static final String TABLE = ManagedBlobQualificationMain.TABLE;

    @Test
    void actualOriginalArrowProducerAndOfficialSdkPublishAndReopenRetainedMediaVersions(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                    .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                    .withCommand("server", "/data");
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            objects.start();
            var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(9000));
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
            try (var gate = new VersionedS3ReadGate(endpoint);
                    var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(credentials).build()) {
                s3.createBucket(request -> request.bucket(BUCKET));
                s3.putBucketVersioning(request -> request.bucket(BUCKET)
                        .versioningConfiguration(version -> version.status(BucketVersioningStatus.ENABLED)));
                try {
                    processes.allowCatalog(CATALOG, "default");
                    var directory = processes.enableCoordinatorQualification(ManagedBlobQualificationMain.class,
                            ManagedBlobQualificationMain.DIRECTORY_PROPERTY, "managed-blob",
                            ManagedBlobRetainedQualification.class);
                    processes.startCoordinatorAndFirstWorker();
                    processes.startSecondWorker();
                    processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance',"
                            + "'warehouse'='s3://" + BUCKET + "/warehouse',"
                            + "'native.storage.s3.endpoint'='" + gate.endpoint() + "','native.storage.s3.region'='us-east-1',"
                            + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                            + "'native.storage.s3.access-key'='minioadmin',"
                            + "'native.storage.s3.secret-key'='minioadmin')",
                            ResultProtocol.GRPC_TLS);
                    processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", ResultProtocol.GRPC_TLS);
                    var request = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                            ProcessSecurityAuthority.TENANT);
                    var staging = directory.resolve("input.staging");
                    JsonMapperFactory.shared().writeValue(staging.toFile(), request);
                    Files.move(staging, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                    var receiptPath = directory.resolve("receipt.json");
                    await("actual Native producer, joined SDK observation and catalog acceptance")
                            .atMost(Duration.ofMinutes(9)).until(() -> processes.coordinatorReceiptReady(receiptPath));
                    var generations = JsonMapperFactory.shared().readValue(
                            receiptPath.toFile(), ManagedBlobQualificationMain.Generations.class);
                    var registrations = processes.reports().registrations().stream()
                            .filter(delivery -> delivery.response().get() != null
                                    && delivery.response().get().statusCode() == 200)
                            .map(delivery -> delivery.request()).toList();
                    assertThat(registrations.stream().map(worker -> worker.workerExecutionIdentity()).distinct())
                            .hasSize(2);
                    var registered = registrations.stream().collect(Collectors.toMap(
                            worker -> "http://" + worker.httpHost() + ":" + worker.httpPort()
                                    + "/v1/native-dataset/control",
                            worker -> worker.workerExecutionIdentity().toProto(), (first, replay) -> {
                                assertThat(replay).isEqualTo(first);
                                return first;
                            }));
                    assertThat(registered).hasSize(2);
                    verifyGenerations(processes, processes.metadataDataSource(), generations, s3, registered);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                    verifyPublicDatasetWindowOfOriginalVersion(processes, generations.initial(), reports, gate);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Managed Blob diagnostics retained at " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private static void verifyPublicDatasetWindowOfOriginalVersion(IndependentLocalProcesses processes,
            ManagedBlobQualificationMain.Receipt initial, java.nio.file.Path reports, VersionedS3ReadGate gate)
            throws Exception {
        String source = CATALOG + ".default." + TABLE;
        String dataset = "spec_catalog.default.historical_blob";
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(source, "1"), "source_query", "SELECT payload FROM " + source,
                "schema", Map.of("payload", "ROW(data VARBINARY, uri VARCHAR)"), "lineage", java.util.List.of(source),
                "retention_until_epoch_ms", java.time.Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", ResultProtocol.GRPC_TLS);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION 1", ResultProtocol.GRPC_TLS);

        String historicalSource = acceptedManifestSha256(processes.metadataDataSource(), initial.fingerprint(), 1);
        var id = new DatasetVersionId("spec_catalog", "default", "historical_blob", 1);
        var pageReport = reports.resolve("published-singleton-fixture.json");
        String originalManifest;
        try (var http = processes.coordinatorClientBuilder().build()) {
            var published = http.trainingDatasets().versionStatus(id);
            originalManifest = published.manifestSha256();
            assertThat(published.sourceVersions()).singleElement()
                    .satisfies(member -> assertThat(member.snapshot()).isEqualTo("1"));
            assertThat(published.manifestSha256()).hasSize(64);
            JsonMapperFactory.shared().writeValue(pageReport.toFile(),
                    Map.of("logicalManifest", published.manifestSha256(), "sourceSnapshot", "1"));
        }
        var blobReport = reports.resolve("independent-native-blob-observation.json");
        JsonMapperFactory.shared().writeValue(blobReport.toFile(), initial);
        processes.restartWithPublicLanceBlobFixture(pageReport, blobReport);
        try (var http = processes.coordinatorClientBuilder().build()) {
            var client = http.trainingDatasets();
            var published = client.versionStatus(id);
            var data = ManagedBlobQualificationMain.mediaBytes(0);
            var exactWindow = new DatasetBlobWindow("payload", 0, 11, 32);
            var window = client.readBlobWindow(published, exactWindow, Duration.ofSeconds(20));
            assertThat(published.manifestSha256()).isEqualTo(originalManifest);
            // An append preserves row zero's bytes; byte equality alone cannot prove the selected version.
            assertThat(window.sourceManifestSha256()).isEqualTo(historicalSource);
            assertThat(window.sizeBytes()).isEqualTo((long) data.length);
            byte[] bytes = window.bytes().orElseThrow();
            assertThat(bytes).containsExactly(java.util.Arrays.copyOfRange(data, 11, 43));

            var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
            var newerRow = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", originalManifest)
                    .put("column", "payload").put("rowId", 1).put("offset", 0).put("length", 1);
            var rejected = api.request("POST",
                    "/v1/training-datasets/spec_catalog/default/historical_blob/versions/1/blob-window", newerRow);
            assertThat(rejected.statusCode()).isEqualTo(400);
            assertThat(rejected.body()).containsAnyOf("Unknown stable Blob row",
                    "Unsupported Dataset Blob field or stable row ID").doesNotContain("dataBase64");
            org.slf4j.LoggerFactory.getLogger(IndependentManagedBlobPublicationE2ETest.class)
                    .info("event=retained_dataset_blob_rest_observed sourceVersion=1 offset=11 bytes=32 "
                                    + "datasetManifestSha256={} sourceManifestSha256={} windowSha256={}",
                            originalManifest, window.sourceManifestSha256(), Sha256Digests.sha256Hex(bytes));
        }
        var report = reports.resolve("blob-flight-fixture-enrollment.json");
        JsonMapperFactory.shared().writeValue(report.toFile(), Map.of("testOnly", true,
                "sourceManifestSha256", historicalSource, "datasetManifestSha256", originalManifest));
        var worker = processes.restartWithPublicLanceBlobFlightFixture(pageReport, blobReport, report);
        verifyNativeHistoricalBlobFlight(processes, id, originalManifest, historicalSource, initial.fingerprint(),
                worker, gate);
    }

    /** A separately named real Flight witness; JSON Blob bytes cannot satisfy these assertions. */
    private static void verifyNativeHistoricalBlobFlight(IndependentLocalProcesses processes, DatasetVersionId id,
            String datasetManifest, String sourceManifest, String fingerprint,
            org.pangrova.protocol.v2.WorkerExecutionIdentity worker, VersionedS3ReadGate gate) throws Exception {
        var data = ManagedBlobQualificationMain.mediaBytes(0);
        try (var http = processes.coordinatorClientBuilder().build()) {
            var client = http.trainingDatasets();
            var version = client.versionStatus(id);
            assertThat(version.manifestSha256()).isEqualTo(datasetManifest);
            var requested = new DatasetBlobWindow("payload", 0, 11, 32);
            var eof = new DatasetBlobWindow("payload", 0, data.length, 0);
            for (var window : java.util.List.of(requested, eof)) {
                try (var cursor = client.openBlobFlight(version, window, Duration.ofSeconds(25))) {
                    var columns = cursor.columns();
                    assertThat(columns).extracting(column -> column.name())
                            .containsExactly("manifest_sha256", "source_manifest_sha256", "size_bytes", "data");
                    assertThat(columns).extracting(column -> column.sqlType())
                            .containsExactly(java.sql.Types.VARBINARY, java.sql.Types.VARBINARY,
                                    java.sql.Types.BIGINT, java.sql.Types.VARBINARY);
                    assertThat(columns).extracting(column -> column.allowsNull())
                            .containsExactly(false, false, true, true);
                    assertThat(cursor.next()).isTrue();
                    assertThat((byte[]) cursor.value(0)).isEqualTo(HexFormat.of().parseHex(datasetManifest));
                    assertThat((byte[]) cursor.value(1)).isEqualTo(HexFormat.of().parseHex(sourceManifest));
                    assertThat(cursor.value(2)).isEqualTo(Long.valueOf(data.length));
                    assertThat((byte[]) cursor.value(3)).containsExactly(java.util.Arrays.copyOfRange(
                            data, (int) window.offset(), (int) window.offset() + window.length()));
                    assertThat(cursor.next()).isFalse();
                    assertThat(cursor.completion()).isPresent();
                    awaitBlobFlightTerminal(processes, cursor.readId(), worker, true);
                    assertBlobReadRoot(processes.metadataDataSource(), cursor.readId(), fingerprint);
                }
            }
        }
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        String route = "/v1/training-datasets/spec_catalog/default/historical_blob/versions/1/blob-flight";
        var intent = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", datasetManifest)
                .put("column", "payload").put("rowId", 0).put("offset", 11).put("length", 32);
        var missing = api.request("POST", route, intent.deepCopy().put("rowId", 1));
        assertThat(missing.statusCode()).isEqualTo(400);
        assertThat(missing.body()).doesNotContain("resultEndpoint");

        // Open a real Worker result admission but do not start a Flight reader. It cannot
        // report transport completion; closing this exact lease must still drain the Worker.
        var unopened = api.request("POST", route, intent);
        assertThat(unopened.statusCode()).isEqualTo(200);
        String readId = JsonMapperFactory.shared().readTree(unopened.body()).get("readId").asText();
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        awaitBlobFlightTerminal(processes, readId, worker, false);
        assertBlobReadRoot(processes.metadataDataSource(), readId, fingerprint);
        await("abandoned Blob Flight read releases its original Dataset lease").atMost(Duration.ofSeconds(35))
                .until(() -> drainedBlobRead(processes.metadataDataSource(), readId));
        verifyCancellationDuringVersionedMediaRead(processes, id, fingerprint, worker, gate);
        org.slf4j.LoggerFactory.getLogger(IndependentManagedBlobPublicationE2ETest.class)
                .info("event=retained_dataset_blob_native_flight_observed sourceVersion=1 "
                        + "datasetManifestSha256={} sourceManifestSha256={} bytes=32",
                        datasetManifest, sourceManifest);
    }

    private static void verifyCancellationDuringVersionedMediaRead(IndependentLocalProcesses processes,
            DatasetVersionId id, String fingerprint, org.pangrova.protocol.v2.WorkerExecutionIdentity worker,
            VersionedS3ReadGate gate) throws Exception {
        var db = processes.metadataDataSource();
        String objectPath;
        String versionId;
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT object_key,version_id FROM managed_lance_blob_stage_members
                WHERE fingerprint=? AND role='MEDIA' AND state='VERIFIED'
                """)) {
            query.setString(1, fingerprint);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                objectPath = "/" + BUCKET + "/" + rows.getString(1);
                versionId = rows.getString(2);
                assertThat(rows.next()).isFalse();
            }
        }
        var held = gate.hold(objectPath, versionId);
        verifyCancellationDuringVersionedMediaRead(processes, id, fingerprint, worker,
                held, held::requireProviderResponse);
    }

    @FunctionalInterface
    interface AwaitProviderResponse {
        void await(Duration timeout) throws Exception;
    }

    static void verifyCancellationDuringVersionedMediaRead(IndependentLocalProcesses processes,
            DatasetVersionId id, String fingerprint, org.pangrova.protocol.v2.WorkerExecutionIdentity worker,
            AutoCloseable held, AwaitProviderResponse providerResponse) throws Exception {
        var db = processes.metadataDataSource();
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            String readId;
            java.util.concurrent.Future<?> reader;
            java.util.concurrent.Future<Integer> closing;
            try (held) {
                reader = executor.submit(() -> {
                    try (var http = processes.coordinatorClientBuilder().build()) {
                        var datasets = http.trainingDatasets();
                        var published = datasets.versionStatus(id);
                        datasets.readBlobWindowFlight(published, new DatasetBlobWindow("payload", 0, 11, 32),
                                Duration.ofSeconds(30));
                        throw new AssertionError("A cancelled immutable range delivered a successful Blob result");
                    } catch (org.pangrova.common.client.exception.PangrovaClientException cancelled) {
                        return null;
                    }
                });
                providerResponse.await(Duration.ofSeconds(15));
                readId = outstandingBlobRead(db, id);
                assertBlobReadRoot(db, readId, fingerprint);
                assertThat(reader.isDone()).isFalse();
                closing = executor.submit(() -> api.request(
                        "DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode());
                await("cancellation entered while the immutable provider response is withheld")
                        .atMost(Duration.ofSeconds(10)).until(() -> blobReadState(db, readId).equals("CLOSING"));
                assertThat(drainedBlobRead(db, readId)).isFalse();
                assertThat(originalBlobReadRootDrained(db, readId, fingerprint)).isFalse();
            }
            assertThat(closing.get(20, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(204);
            reader.get(25, java.util.concurrent.TimeUnit.SECONDS);
            awaitBlobFlightTerminal(processes, readId, worker, false);
            await("cancelled immutable range drained the original Dataset read")
                    .atMost(Duration.ofSeconds(35)).until(() -> drainedBlobRead(db, readId));
        } finally {
            executor.shutdownNow();
        }
    }

    private static boolean originalBlobReadRootDrained(DataSource db, String readId, String fingerprint)
            throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT drained_at IS NOT NULL FROM managed_source_task_read_roots
                WHERE execution_id=? AND source_format='LANCE' AND fingerprint=?
                """)) {
            query.setString(1, readId);
            query.setString(2, fingerprint);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                boolean drained = rows.getBoolean(1);
                assertThat(rows.next()).isFalse();
                return drained;
            }
        }
    }

    private static String outstandingBlobRead(DataSource db, DatasetVersionId id) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT read_id FROM training_dataset_read_leases
                WHERE catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                  AND state IN ('PREPARING','ACTIVE')
                """)) {
            query.setString(1, id.catalog());
            query.setString(2, id.schema());
            query.setString(3, id.name());
            query.setLong(4, id.version());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                String readId = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return readId;
            }
        }
    }

    private static String blobReadState(DataSource db, String readId) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
            query.setString(1, readId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getString(1);
            }
        }
    }

    static void awaitBlobFlightTerminal(IndependentLocalProcesses processes, String readId,
            org.pangrova.protocol.v2.WorkerExecutionIdentity worker, boolean success) {
        await("exact Blob Flight Worker terminal proof").atMost(Duration.ofSeconds(35)).until(() ->
                processes.reports().deliveries().stream()
                        .filter(delivery -> readId.equals(delivery.report().queryId())
                                && delivery.response().get() != null && delivery.response().get().statusCode() == 200)
                        .map(delivery -> delivery.report().terminalEvidence()).filter(java.util.Objects::nonNull)
                        .map(evidence -> evidence.report())
                        .anyMatch(report -> report.getAttempt().getWorkerExecutionIdentity().equals(worker)
                                && report.getExecutionDrainState() == org.pangrova.protocol.v2.ExecutionDrainState
                                        .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                                && (success ? report.hasNativeResultDelivery()
                                                && report.getNativeResultDelivery().getPayloadBatches() == 1
                                                && report.getNativeResultDelivery().getTransportCompleteNanos() > 0
                                                // Descriptor verification is a real read even at exact EOF.
                                                && report.hasUsage() && report.getUsage().getObjectStoreReadBytes() > 0
                                        : !report.hasNativeResultDelivery())));
    }

    static void assertBlobReadRoot(DataSource db, String readId, String fingerprint) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT source_format,fingerprint FROM managed_source_task_read_roots WHERE execution_id=?
                """)) {
            query.setString(1, readId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("LANCE");
                assertThat(rows.getString(2)).isEqualTo(fingerprint);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static boolean drainedBlobRead(DataSource db, String readId) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT state,drained_at FROM training_dataset_read_leases WHERE read_id=?
                """)) {
            query.setString(1, readId);
            try (var rows = query.executeQuery()) {
                return rows.next() && "DRAINED".equals(rows.getString(1)) && rows.getTimestamp(2) != null && !rows.next();
            }
        }
    }

    private static String acceptedManifestSha256(DataSource db, String fingerprint, long version) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT manifest_sha256 FROM managed_source_publications
                WHERE fingerprint=? AND published_version=? AND state='ACCEPTED'
                """)) {
            query.setString(1, fingerprint);
            query.setLong(2, version);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                byte[] sha = rows.getBytes(1);
                assertThat(sha).hasSize(32);
                assertThat(rows.next()).isFalse();
                return HexFormat.of().formatHex(sha);
            }
        }
    }

    private static void verifyGenerations(IndependentLocalProcesses processes, DataSource db, ManagedBlobQualificationMain.Generations generations,
            S3Client s3, Map<String, WorkerExecutionIdentity> workers) throws Exception {
        var initial = generations.initial();
        var appended = generations.appended();
        var inherited = generations.inherited();
        assertThat(appended.executionId()).isNotEqualTo(initial.executionId());
        assertThat(appended.fingerprint()).isNotEqualTo(initial.fingerprint());
        assertThat(inherited.fingerprint()).isEqualTo(appended.fingerprint());
        assertThat(inherited.executionId()).isEqualTo(appended.executionId());
        assertThat(Set.of(initial.readOwner(), appended.readOwner(), inherited.readOwner())).hasSize(3);
        verifyRead(db, initial, 0);
        verifyRead(db, inherited, 0);
        verifyRead(db, appended, 1);
        var referenced = generations.referenced();
        assertThat(referenced.executionId()).isNotEqualTo(appended.executionId());
        assertThat(referenced.fingerprint()).isNotEqualTo(appended.fingerprint());
        verifyRead(db, referenced, 1);
        long originalData = verifyPublication(processes, db, initial, s3, workers, 1, 0, null);
        long currentData = verifyPublication(processes, db, appended, s3, workers, 2, originalData, initial.fingerprint());
        assertThat(currentData).isGreaterThan(originalData);
        long copiedData = verifyPublication(processes, db, referenced, s3, workers, 3, currentData, appended.fingerprint());
        assertThat(copiedData).isGreaterThan(currentData);
        verifyInheritedMembers(db, initial.fingerprint(), appended.fingerprint(), originalData);
        verifyInheritedMembers(db, appended.fingerprint(), referenced.fingerprint(), currentData);
        PublishedLanceSchemaOracle.verifyOriginalMediaHold(processes, appended.fingerprint(), referenced.executionId());
    }

    private static long verifyPublication(IndependentLocalProcesses processes, DataSource db,
            ManagedBlobQualificationMain.Receipt receipt, S3Client s3,
            Map<String, WorkerExecutionIdentity> registeredWorkers, int version, long priorData, String inherited)
            throws Exception {
        var admission = OriginalBlobAdmissionEvidence.read(processes, receipt.executionId());
        var entry = admission.receipt();
        assertThat(entry.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(entry.sourceKind())
                .isEqualTo(org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT);
        assertThat(entry.fingerprint()).isEqualTo(receipt.fingerprint());
        assertThat(entry.expectedHead()).isEqualTo(version);
        assertThat(entry.committedHead()).isEqualTo(version + 1L);
        assertThat(admission.base()).isEqualTo(version - 1L);
        assertThat(entry.table()).isEqualTo(processes.lance(CATALOG, "default", TABLE).table());
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT h.visible_version,h.row_count AS current_rows,p.state,p.published_version,p.row_count,
                       p.inherited_membership,b.member_count,b.candidate_observation_bytes,
                       b.retirement_bytes,s.candidate_observation_sha256,s.data_count,
                       b.candidate_observer_endpoint,i.worker_endpoint,i.invocation_id AS producer_invocation,
                       i.state AS producer_state,o.invocation_id AS observer_invocation,
                       o.state AS observer_state,o.worker_endpoint AS observer_worker,
                       o.execution_id AS observer_execution,o.request_sha256 AS observer_request,
                       o.response_sha256 AS observer_response
                FROM managed_source_heads h JOIN managed_source_publications p
                    ON p.catalog_name=h.catalog_name AND p.table_id=h.table_id
                JOIN managed_lance_blob_stages b USING(fingerprint)
                JOIN managed_source_prepare_invocations i ON i.invocation_id=b.invocation_id
                JOIN managed_source_prepare_invocations o ON o.invocation_id=b.candidate_observer_invocation_id
                JOIN managed_source_exact_closure_seals s ON s.fingerprint=p.fingerprint
                WHERE p.fingerprint=? AND h.catalog_name=? AND h.table_name=?
                """)) {
            query.setString(1, receipt.fingerprint());
            query.setString(2, CATALOG);
            query.setString(3, TABLE);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("visible_version")).isEqualTo(3);
                assertThat(row.getLong("current_rows")).isEqualTo(3);
                assertThat(row.getLong("published_version")).isEqualTo(version);
                assertThat(row.getLong("row_count")).isEqualTo(version);
                assertThat(row.getString("inherited_membership")).isEqualTo(inherited);
                assertThat(row.getString("state")).isEqualTo("ACCEPTED");
                long dataCount = row.getLong("data_count");
                assertThat(dataCount).isEqualTo(priorData + row.getInt("member_count") - 2);
                assertThat(row.getBytes("retirement_bytes")).isNotEmpty();
                String producer = row.getString("worker_endpoint");
                String observer = row.getString("candidate_observer_endpoint");
                assertThat(producer).isNotBlank();
                assertThat(observer).isNotBlank().isNotEqualTo(producer);
                assertThat(Set.of(producer, observer)).isEqualTo(registeredWorkers.keySet());
                byte[] observationBytes = row.getBytes("candidate_observation_bytes");
                assertThat(row.getBytes("candidate_observation_sha256"))
                        .isEqualTo(Sha256Digests.sha256().digest(observationBytes));
                var observed = LanceBlobCandidateObserveResult.parseFrom(observationBytes);
                assertThat(observed.getSdkJoined()).isTrue();
                verifyIndependentObserver(row, receipt, registeredWorkers.get(observer), observed, observationBytes);
                assertThat(observed.getRows()).isEqualTo(version);
                assertThat(observed.getFieldRowsCount()).isEqualTo(1);
                assertThat(observed.getFieldRows(0).hasFieldId()).isTrue();
                assertThat(observed.getFieldRows(0).getRowsSha256().toByteArray())
                        .isEqualTo(expectedMediaRows(version));
                int members = row.getInt("member_count");
                assertThat(verifyExactMembers(db, receipt.fingerprint(), s3)).isEqualTo(members);
                assertThat(row.next()).isFalse();
                return dataCount;
            }
        }
    }

    private static void verifyIndependentObserver(java.sql.ResultSet row,
            ManagedBlobQualificationMain.Receipt receipt, WorkerExecutionIdentity registered,
            LanceBlobCandidateObserveResult observed, byte[] observationBytes) throws Exception {
        assertThat(row.getString("producer_state")).isEqualTo("DRAINED");
        assertThat(row.getString("observer_state")).isEqualTo("DRAINED");
        assertThat(row.getString("observer_worker")).isEqualTo(row.getString("candidate_observer_endpoint"));
        assertThat(row.getString("observer_execution")).isEqualTo(receipt.executionId());
        assertThat(row.getString("observer_invocation")).isNotEqualTo(row.getString("producer_invocation"));
        assertThat(observed.hasOriginalObserver()).isTrue();
        var proof = observed.getOriginalObserver();
        assertThat(proof.getInvocationId()).isEqualTo(row.getString("observer_invocation"));
        assertThat(proof.getRequestSha256().toByteArray()).isEqualTo(row.getBytes("observer_request"));
        assertThat(proof.getTargetWorker()).isEqualTo(registered);
        assertThat(row.getBytes("observer_response")).isEqualTo(Sha256Digests.sha256().digest(observationBytes));
    }

    private static void verifyInheritedMembers(DataSource db, String initial, String next, long expected)
            throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM managed_source_exact_closure_members old_member
                JOIN managed_source_exact_closure_members new_member
                  ON new_member.relative_path=old_member.relative_path
                  AND new_member.receipt_fingerprint=old_member.receipt_fingerprint
                WHERE old_member.fingerprint=? AND new_member.fingerprint=?
                """)) {
            query.setString(1, initial);
            query.setString(2, next);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong(1)).isEqualTo(expected);
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void verifyRead(DataSource db, ManagedBlobQualificationMain.Receipt receipt, int row)
            throws Exception {
        assertThat(receipt.readBytes()).isEqualTo(ManagedBlobQualificationMain.MEDIA_BYTES);
        byte[] expected = ManagedBlobQualificationMain.mediaBytes(row);
        assertThat(receipt.readSha256()).isEqualTo(HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(expected)));
        final int window = 32 * 1024;
        assertThat(receipt.ranges()).containsExactly(
                range(expected, expected.length - window - 17, window + 17),
                range(expected, window - 13, 2 * window + 31),
                range(expected, 2 * window + 11, window / 2 + 7));
        verifyReleasedRead(db, receipt);
    }

    private static void verifyReleasedRead(DataSource db, ManagedBlobQualificationMain.Receipt receipt)
            throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT released_at FROM managed_source_retained_snapshot_pins
                WHERE fingerprint=? AND owner_namespace=? AND owner_generation=0 AND owner_attempt='read'
                """)) {
            query.setString(1, receipt.fingerprint());
            query.setString(2, receipt.readOwner());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getTimestamp("released_at")).isNotNull();
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static int verifyExactMembers(DataSource db, String fingerprint, S3Client s3) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT role,object_key,bytes,sha256,version_id,state FROM managed_lance_blob_stage_members
                WHERE fingerprint=? ORDER BY ordinal
                """)) {
            query.setString(1, fingerprint);
            try (var rows = query.executeQuery()) {
                int count = 0;
                boolean media = false;
                while (rows.next()) {
                    media |= "MEDIA".equals(rows.getString("role"));
                    assertThat(rows.getString("state")).isEqualTo("VERIFIED");
                    String version = rows.getString("version_id");
                    assertThat(version).isNotBlank();
                    String key = rows.getString("object_key");
                    try (var object = s3.getObject(request -> request.bucket(BUCKET).key(key).versionId(version))) {
                        assertThat(object.response().versionId()).isEqualTo(version);
                        byte[] buffer = new byte[64 * 1024];
                        var digest = Sha256Digests.sha256();
                        long length = 0;
                        for (int bytes = object.read(buffer); bytes >= 0; bytes = object.read(buffer)) {
                            digest.update(buffer, 0, bytes);
                            length += bytes;
                        }
                        assertThat(length).isEqualTo(rows.getLong("bytes"));
                        assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(rows.getString("sha256"));
                    }
                    count++;
                }
                assertThat(media).isTrue();
                return count;
            }
        }
    }

    private static ManagedBlobRetainedQualification.RangeRead range(byte[] media, int offset, int length) {
        var digest = Sha256Digests.sha256();
        digest.update(media, offset, length);
        return new ManagedBlobRetainedQualification.RangeRead(offset, length,
                HexFormat.of().formatHex(digest.digest()));
    }

    private static byte[] expectedMediaRows(int rows) {
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.lance.managed-blob.rows.v1\0".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(rows).array());
        for (int row = 0; row < rows; row++) {
            byte[] media = ManagedBlobQualificationMain.mediaBytes(Math.min(row, 1));
            digest.update((byte) 1);
            digest.update(ByteBuffer.allocate(Long.BYTES).putLong(media.length).array());
            digest.update(Sha256Digests.sha256().digest(media));
        }
        return digest.digest();
    }
}
