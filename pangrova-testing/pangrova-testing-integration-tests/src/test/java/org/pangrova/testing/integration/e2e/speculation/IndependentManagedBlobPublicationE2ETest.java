package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetBlobWindow;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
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
            try (var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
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
                            + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                            + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                            + "'native.storage.s3.access-key'='minioadmin',"
                            + "'native.storage.s3.secret-key'='minioadmin')",
                            ResultProtocol.GRPC_TLS);
                    processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", ResultProtocol.GRPC_TLS);
                    var request = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                            ProcessSecurityAuthority.TENANT);
                    OriginalBlobAdmissionEvidence.install(processes.metadataDataSource());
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
                    verifyGenerations(processes.metadataDataSource(), generations, s3, registered);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                    verifyPublicDatasetWindowOfOriginalVersion(processes, generations.initial(), reports);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Managed Blob diagnostics retained at " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private static void verifyPublicDatasetWindowOfOriginalVersion(IndependentLocalProcesses processes,
            ManagedBlobQualificationMain.Receipt initial, java.nio.file.Path reports) throws Exception {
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
            assertThat(window.sourceManifestSha256()).matches("[0-9a-f]{64}");
            assertThat(window.sizeBytes()).isEqualTo((long) data.length);
            assertThat(window.bytes().orElseThrow()).containsExactly(java.util.Arrays.copyOfRange(data, 11, 43));
        }
    }

    private static void verifyGenerations(DataSource db, ManagedBlobQualificationMain.Generations generations,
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
        long originalData = verifyPublication(db, initial, s3, workers, 1, 0, null);
        long currentData = verifyPublication(db, appended, s3, workers, 2, originalData, initial.fingerprint());
        assertThat(currentData).isGreaterThan(originalData);
        long copiedData = verifyPublication(db, referenced, s3, workers, 3, currentData, appended.fingerprint());
        assertThat(copiedData).isGreaterThan(currentData);
        verifyInheritedMembers(db, initial.fingerprint(), appended.fingerprint(), originalData);
        verifyInheritedMembers(db, appended.fingerprint(), referenced.fingerprint(), currentData);
        PublishedLanceSchemaOracle.verifyOriginalMediaHold(db, appended.fingerprint(), referenced.executionId());
    }

    private static long verifyPublication(DataSource db, ManagedBlobQualificationMain.Receipt receipt, S3Client s3,
            Map<String, WorkerExecutionIdentity> registeredWorkers, int version, long priorData, String inherited)
            throws Exception {
        var entry = new JdbcWriteCommitJournal(db).getReceipt(receipt.executionId()).orElseThrow();
        assertThat(entry.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(entry.commitFingerprint()).isEqualTo(receipt.fingerprint());
        assertThat(entry.publication().publishedVersion()).isEqualTo(version);
        assertThat(entry.baseSnapshotId()).isEqualTo(version - 1);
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
