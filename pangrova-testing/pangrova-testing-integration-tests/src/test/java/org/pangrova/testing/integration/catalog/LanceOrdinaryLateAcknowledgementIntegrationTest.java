package org.pangrova.testing.integration.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import org.pangrova.worker.jni.enums.OrdinaryFileReceiptPhase;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** One actual official provider response joins after the original execution deadline, retaining only its version. */
public class LanceOrdinaryLateAcknowledgementIntegrationTest {
    private static final long MIB = 1024L * 1024;

    @TempDir Path directory;

    @Test
    void alreadyStartedProviderResponseSurvivesOriginalDeadline() throws Exception {
        try (var authority = IndexQualificationAuthority.open(directory)) {
            exercise(authority, directory);
        }
    }

    /** The local protocol fixture delays only the genuine version response, not a manufactured receipt. */
    public static void exercise(IndexQualificationAuthority authority, Path directory) throws Exception {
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
            var worker = LanceOrdinaryFileOwnerIntegrationTest.liveWorker(authority);
            var workerIdentity = worker.identity();
            var plan = io.substrait.proto.Plan.newBuilder().setVersion(io.substrait.proto.Version.newBuilder()
                    .setMajorNumber(1)).build();
            var original = LanceOrdinaryFileOwnerIntegrationTest.original(authority, wire.endpoint(), worker,
                    ignored -> Sha256Digests.sha256().digest(new byte[] {1}), plan, 4 * MIB, null,
                    Duration.ofSeconds(20));
            var task = TaskRequest.parseFrom(original.task().task());
            var scope = original.location();
            var registration = new WorkerRegistrationIdentity(worker.id(), workerIdentity.getAdmissionDomainId(),
                    workerIdentity.getIncarnationId());
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var body = Files.readAllBytes(sdkFile);
            var sha = Sha256Digests.sha256().digest(body);
            try (var transport = new OrdinaryFileCustodyTestTransport(ca, authority.registry(),
                    registration, original.exchange());
                    var provider = new OssObjectStoreAccessorProvider(
                            new StaticCredentialsProvider("fixture", "fixture"), trust)) {
                var callback = transport.callbacks(task, ByteString.copyFrom(
                        HexFormat.of().parseHex(scope.revisionScopeSha256())));
                assertThat(callback.start(body.length, sha).phase())
                        .isEqualTo(OrdinaryFileReceiptPhase.PUT_ONCE);
                var output = new org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output(
                        org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole.DATA,
                        0, body.length, HexFormat.of().formatHex(sha));
                var stage = original.files().openOrdinaryFile(original.task());
                var slot = stage.retained(output).slot();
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
                assertThat(authority.anchors().current(task.getAttempt().getQueryOrJobId())
                        .filter(anchor -> anchor.expiresAt().isAfter(java.time.Instant.now()))).isEmpty();
                var retained = stage.retained(output);
                assertThat(retained.slot()).isEqualTo(slot);
                assertThat(retained.state())
                        .isEqualTo(org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.ACKNOWLEDGED);
                assertThat(retained.revision()).contains(originalVersion);
                assertThat(retained.slot().output().bytes()).isEqualTo(body.length);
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
