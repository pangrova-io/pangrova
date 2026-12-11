package org.pangrova.testing.integration.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.jni.NativeOrdinaryFileCallbacks;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** One actual official provider response joins after the original execution deadline, retaining only its version. */
public class LanceOrdinaryLateAcknowledgementIntegrationTest {
    private static final long MIB = 1024L * 1024;

    @TempDir Path directory;

    @Test
    void alreadyStartedProviderResponseSurvivesOriginalDeadline() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    /** The local protocol fixture delays only the genuine version response, not a manufactured receipt. */
    public static void exercise(DataSource db, Path directory) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        Path sdkFile = LanceOrdinaryFileOwnerIntegrationTest.localSdkFile(directory);
        var replyAfter = new AtomicLong();
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(ca.root(),
                        ca.issue("ordinary-late-version", "localhost", false)), bytes -> {
                    waitForOriginalResponse(replyAfter.get());
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var workerIdentity = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                    .setIncarnationId(UUID.randomUUID().toString()).build();
            var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker(UUID.randomUUID().toString(), workerIdentity);
            var plan = io.substrait.proto.Plan.newBuilder().setVersion(io.substrait.proto.Version.newBuilder()
                    .setMajorNumber(1)).build();
            var original = LanceOrdinaryFileOwnerIntegrationTest.original(db, wire.endpoint(), worker,
                    ignored -> Sha256Digests.sha256().digest(new byte[] {1}), plan, 4 * MIB, null,
                    Duration.ofSeconds(20));
            var task = TaskRequest.parseFrom(original.task().task());
            var scope = original.location();
            var registration = new WorkerRegistrationIdentity(worker.id(), workerIdentity.getAdmissionDomainId(),
                    workerIdentity.getIncarnationId());
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var body = Files.readAllBytes(sdkFile);
            var sha = Sha256Digests.sha256().digest(body);
            try (var transport = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(db),
                    registration, original.exchange());
                    var provider = new OssObjectStoreAccessorProvider(
                            new StaticCredentialsProvider("fixture", "fixture"), trust)) {
                var callback = transport.callbacks(task, ByteString.copyFrom(
                        HexFormat.of().parseHex(scope.revisionScopeSha256())));
                assertThat(callback.start(body.length, sha).phase())
                        .isEqualTo(NativeOrdinaryFileCallbacks.Phase.PUT_ONCE);
                var allocation = task.getExecutionOptions().getWrite().getOutputBinding().getLance().getOrdinaryFile();
                var path = allocation.getDataUri().substring(task.getExecutionOptions().getWrite().getOutputBinding()
                        .getLance().getDatasetUri().length() + 1);
                // The original task deadline precedes the original execution lease by exactly one second.
                replyAfter.set(task.getDeadlineEpochMs() + 1100);
                var accessor = provider.accessor(scope.profile());
                org.pangrova.common.file.ExactObjectRevision originalVersion;
                try (var input = Files.newInputStream(sdkFile)) {
                    originalVersion = accessor.putReservedRevision(scope, path, input, body.length,
                            "application/octet-stream");
                }
                assertThat(System.currentTimeMillis()).isGreaterThanOrEqualTo(replyAfter.get());
                // The real provider response has returned. Its receipt is not a new task or execution lease.
                byte[] encoded = ObjectRevisionCodec.encode(originalVersion).toByteArray();
                callback.acknowledge(body.length, sha, encoded);
                callback.acknowledge(body.length, sha, encoded);
                assertThat(wire.requests()).filteredOn(request -> request.method().equals("PUT")).hasSize(1);
                // The official SDK verifies bucket versioning before PUT, but the expired task
                // performs no independent object-version stat/read after its actual receipt.
                assertThat(wire.requests()).noneMatch(request -> request.path().equals(
                        "/bucket/" + originalVersion.objectKey())
                        && (request.method().equals("GET") || request.method().equals("HEAD")));
                try (var c = db.getConnection(); var read = c.prepareStatement("""
                        SELECT s.state,s.object_version,s.bytes,a.expires_at<clock_timestamp() AS expired
                        FROM write_commit_reserved_objects s JOIN execution_anchor a ON a.execution_id=s.execution_id
                        WHERE s.ordinary_slot_role='DATA' AND s.execution_id=?
                        """)) {
                    read.setString(1, task.getAttempt().getQueryOrJobId());
                    try (var row = read.executeQuery()) {
                        assertThat(row.next()).isTrue();
                        assertThat(row.getBoolean("expired")).isTrue();
                        assertThat(row.getString("state")).isEqualTo("ACKNOWLEDGED");
                        assertThat(row.getString("object_version")).isEqualTo(originalVersion.versionId());
                        assertThat(row.getLong("bytes")).isEqualTo(body.length);
                        assertThat(row.next()).isFalse();
                    }
                }
                assertThat(wire.historicalObject("/bucket/" + originalVersion.objectKey(),
                        originalVersion.versionId())).isPresent();
            }
        }
    }

    private static void waitForOriginalResponse(long epochMs) {
        long delay = epochMs - System.currentTimeMillis();
        if (delay <= 0) return;
        try {
            Thread.sleep(delay);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Original local provider response interrupted", interrupted);
        }
    }
}
