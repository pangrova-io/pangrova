package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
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
    void actualOriginalArrowProducerAndOfficialSdkPublishOneRetainedMediaVersion() throws Exception {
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
                            + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                            ResultProtocol.GRPC_TLS);
                    processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", ResultProtocol.GRPC_TLS);
                    var request = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                            ProcessSecurityAuthority.TENANT);
                    var staging = directory.resolve("input.staging");
                    JsonMapperFactory.shared().writeValue(staging.toFile(), request);
                    Files.move(staging, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                    var receiptPath = directory.resolve("receipt.json");
                    await("actual Native producer, joined SDK observation and catalog acceptance")
                            .atMost(Duration.ofMinutes(3)).until(() -> Files.isRegularFile(receiptPath));
                    var receipt = JsonMapperFactory.shared().readValue(
                            receiptPath.toFile(), ManagedBlobQualificationMain.Receipt.class);
                    var registrations = processes.reports().registrations().stream()
                            .filter(delivery -> delivery.response().get() != null
                                    && delivery.response().get().statusCode() == 200)
                            .map(delivery -> delivery.request()).toList();
                    assertThat(registrations.stream().map(worker -> worker.workerExecutionIdentity()).distinct())
                            .hasSize(2);
                    var registered = registrations.stream()
                            .map(worker -> "http://" + worker.httpHost() + ":" + worker.httpPort()
                                    + "/v1/native-dataset/control")
                            .collect(Collectors.toSet());
                    assertThat(registered).hasSize(2);
                    verifyPublication(processes.metadataDataSource(), receipt, s3, registered);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Managed Blob diagnostics retained at " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private static void verifyPublication(DataSource db, ManagedBlobQualificationMain.Receipt receipt, S3Client s3,
            Set<String> registeredWorkers) throws Exception {
        var entry = new JdbcWriteCommitJournal(db).getEntry(receipt.executionId()).orElseThrow();
        assertThat(entry.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(entry.commitFingerprint()).isEqualTo(receipt.fingerprint());
        assertThat(entry.publication().publishedVersion()).isOne();
        assertThat(receipt.readBytes()).isEqualTo(ManagedBlobQualificationMain.MEDIA_BYTES);
        byte[] expected = ManagedBlobQualificationMain.mediaBytes();
        assertThat(receipt.readSha256()).isEqualTo(HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(expected)));
        final int window = 32 * 1024;
        assertThat(receipt.ranges()).containsExactly(
                range(expected, expected.length - window - 17, window + 17),
                range(expected, window - 13, 2 * window + 31),
                range(expected, 2 * window + 11, window / 2 + 7));
        verifyReleasedRead(db, receipt);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT h.visible_version,h.row_count,p.state,b.member_count,b.candidate_observation_bytes,
                       b.retirement_bytes,s.candidate_observation_sha256,s.data_count,
                       b.candidate_observer_endpoint,i.worker_endpoint
                FROM managed_source_heads h JOIN managed_source_publications p
                    ON p.catalog_name=h.catalog_name AND p.table_id=h.table_id
                JOIN managed_lance_blob_stages b USING(fingerprint)
                JOIN managed_source_prepare_invocations i ON i.invocation_id=b.invocation_id
                JOIN managed_source_exact_closure_seals s ON s.fingerprint=p.fingerprint
                WHERE p.fingerprint=? AND h.catalog_name=? AND h.table_name=?
                """)) {
            query.setString(1, receipt.fingerprint());
            query.setString(2, CATALOG);
            query.setString(3, TABLE);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("visible_version")).isOne();
                assertThat(row.getLong("row_count")).isOne();
                assertThat(row.getString("state")).isEqualTo("ACCEPTED");
                assertThat(row.getLong("data_count")).isEqualTo(row.getInt("member_count") - 2);
                assertThat(row.getBytes("retirement_bytes")).isNotEmpty();
                String producer = row.getString("worker_endpoint");
                String observer = row.getString("candidate_observer_endpoint");
                assertThat(producer).isNotBlank();
                assertThat(observer).isNotBlank().isNotEqualTo(producer);
                assertThat(Set.of(producer, observer)).isEqualTo(registeredWorkers);
                byte[] observationBytes = row.getBytes("candidate_observation_bytes");
                assertThat(row.getBytes("candidate_observation_sha256"))
                        .isEqualTo(Sha256Digests.sha256().digest(observationBytes));
                var observed = LanceBlobCandidateObserveResult.parseFrom(observationBytes);
                assertThat(observed.getSdkJoined()).isTrue();
                assertThat(observed.getRows()).isOne();
                assertThat(observed.getFieldRowsCount()).isEqualTo(1);
                assertThat(observed.getFieldRows(0).hasFieldId()).isTrue();
                assertThat(observed.getFieldRows(0).getRowsSha256().toByteArray()).isEqualTo(expectedMediaRows());
                int members = row.getInt("member_count");
                assertThat(verifyExactMembers(db, receipt.fingerprint(), s3)).isEqualTo(members);
                assertThat(row.next()).isFalse();
            }
        }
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

    private static byte[] expectedMediaRows() {
        byte[] media = ManagedBlobQualificationMain.mediaBytes();
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.lance.managed-blob.rows.v1\0".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(1).array());
        digest.update((byte) 1);
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(media.length).array());
        digest.update(Sha256Digests.sha256().digest(media));
        return digest.digest();
    }
}
