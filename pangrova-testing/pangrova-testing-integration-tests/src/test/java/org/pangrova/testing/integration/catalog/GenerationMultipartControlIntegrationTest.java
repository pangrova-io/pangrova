package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.generation.GenerationMultipartEndpoint;
import org.pangrova.coordinator.generation.GenerationMultipartTaskControl;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationMultipart;
import org.pangrova.persistence.generation.api.exception.GenerationStorageException;
import org.pangrova.protocol.http.GenerationMultipartCall;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.coordinator.bootstrap.MetaDatasetExportFixture;
import org.pangrova.worker.jni.NativeMultipartCallbacks;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real committed journal and mTLS callback round trip, with provider responses supplied by the test. */
class GenerationMultipartControlIntegrationTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyIssuedProcessCanRetainAndReopenOriginalReceipts(boolean loseReplies, @TempDir Path directory)
            throws Exception {
        exercise(loseReplies, directory, new MultipartCommitLoss(MultipartCommitLoss.Outcome.NORMAL), false);
    }

    @Test
    void observesOriginalReceiptsAcrossBothMetaAndWorkerReplyLoss(@TempDir Path directory) throws Exception {
        var loss = new MultipartCommitLoss(MultipartCommitLoss.Outcome.COMMITTED);
        exercise(true, directory, loss, false);
        assertThat(loss.injections()).isEqualTo(5);
    }

    @Test
    void observesOnlyCommittedAbortOnTheOriginalLease(@TempDir Path directory) throws Exception {
        var loss = new MultipartCommitLoss(MultipartCommitLoss.Outcome.COMMITTED);
        exercise(true, directory, loss, true);
        assertThat(loss.injections()).isEqualTo(2);
    }

    @Test
    void cannotRecoverRolledBackUploadFromInitiatingState(@TempDir Path directory) throws Exception {
        var loss = new MultipartCommitLoss(MultipartCommitLoss.Outcome.ROLLED_BACK);
        exercise(false, directory, loss, false);
        assertThat(loss.injections()).isEqualTo(1);
    }

    private static void exercise(boolean loseReplies, Path directory, MultipartCommitLoss loss, boolean abort)
            throws Exception {
        try (var fixture = MetaDatasetExportFixture.multipart(directory)) {
            exchange(loseReplies, fixture, loss, abort);
        }
    }

    private static void exchange(boolean loseReplies, MetaDatasetExportFixture.Multipart fixture,
            MultipartCommitLoss loss, boolean abort) throws Exception {
        var prepared = fixture.prepared();
        var job = prepared.job();
        var lease = prepared.lease();
        var control = new GenerationMultipartTaskControl(loss.wrap(fixture.journal()), prepared, () -> lease,
                Clock.systemUTC());
        var peer = fixture.worker();
        var issued = fixture.attempt();
        var endpoint = new GenerationMultipartEndpoint((registered, attempt) ->
                peer.equals(registered) && issued.equals(attempt) ? Optional.of(control) : Optional.empty());
        var load = GenerationMultipartCall.newBuilder().setAttempt(issued).setOrdinal(0)
                .setLoad(GenerationMultipartCall.Empty.getDefaultInstance());
        var foreign = new WorkerRegistrationIdentity(peer.workerId(), peer.admissionDomainId(), UUID.randomUUID().toString());
        assertThatThrownBy(() -> endpoint.exchange(foreign, load.build().toByteArray()))
                .hasMessageContaining("another Worker process");
        assertThatThrownBy(() -> endpoint.exchange(peer, load.setAttempt(issued.toBuilder()
                .setFencingToken(lease.fencingToken() + 1)).build().toByteArray()))
                .hasMessageContaining("attempt is unavailable");
        var ordinary = new OrdinaryFileCustodyExchange(id -> { throw new AssertionError(id); },
                new NativeWriteCommitTracker(), ignored -> { throw new AssertionError("Unexpected ordinary write"); });
        try (var transport = new OrdinaryFileCustodyTestTransport(fixture, ordinary, endpoint)) {
            var request = TaskRequest.newBuilder().setAttempt(issued)
                    .setDeadlineEpochMs(lease.expiresAt().toEpochMilli()).build();
            var callbacks = new NativeMultipartCallbacks(transport.reporter().multipartControl(request));
            String attempt = Sha256Digests.sha256Hex(lease.pageId() + ":" + lease.fencingToken());
            long size = GenerationMultipart.PART_BYTES + 137;
            byte[] digest = Sha256Digests.sha256().digest(new byte[Math.toIntExact(size)]);
            byte[] target = (job.stagingUri() + "/attempt-" + attempt + "/chunk-0/TABULAR_DATA-"
                    + HexFormat.of().formatHex(digest) + ".bin").getBytes(UTF_8);
            assertThat(callbacks.reserve(0, target, digest, size).phase()).isEqualTo("RESERVED".getBytes(UTF_8));
            callbacks.beginInitiation(0);
            assertThat(fixture.journal().load(lease, 0, Instant.now()).phase()).isEqualTo(MultipartPhase.INITIATING);
            var upload = "upload-id".getBytes(UTF_8);
            if (loseReplies) transport.loseNextMultipartReply();
            loss.arm();
            if (loss.rollback()) {
                assertThatThrownBy(() -> control.recordUpload(0, "upload-id"))
                        .isInstanceOf(GenerationStorageException.class);
                assertThat(control.load(0).phase()).isEqualTo(MultipartPhase.INITIATING);
                assertThat(control.load(0).uploadId()).isEmpty();
                return;
            }
            callbacks.recordUpload(0, upload);
            if (abort) {
                callbacks.beginAbort(0);
                loss.arm();
                transport.loseNextMultipartReply();
                callbacks.recordAbort(0, upload);
                var aborted = fixture.journal().load(lease, 0, Instant.now());
                assertThat(aborted.phase()).isEqualTo(MultipartPhase.ABORTED);
                assertThat(aborted.uploadId()).contains("upload-id");
                assertThat(aborted.completion()).isEmpty();
                assertThat(aborted.verification()).isEmpty();
                assertThat(transport.multipartCalls()).containsExactly("RESERVE", "BEGIN_INITIATION",
                        "RECORD_UPLOAD", "LOAD", "BEGIN_ABORT", "RECORD_ABORT", "LOAD");
                return;
            }
            for (int number = 1; number <= 2; number++) {
                callbacks.beginPart(0, number);
                if (loseReplies && number == 1) transport.loseNextMultipartReply();
                loss.arm();
                callbacks.recordPart(0, upload, number, number == 1 ? GenerationMultipart.PART_BYTES : 137,
                        ("etag-" + number).getBytes(UTF_8));
                if (loseReplies && number == 1) {
                    // An identical part count in the original journal cannot confirm a different ETag.
                    transport.loseNextMultipartRequest();
                    assertThatThrownBy(() -> callbacks.recordPart(0, upload, 1, GenerationMultipart.PART_BYTES,
                            "different-etag".getBytes(UTF_8))).isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("outcome unknown");
                }
            }
            assertThat(callbacks.partsAfter(0, 0)).extracting(NativeMultipartCallbacks.PartReceipt::number)
                    .containsExactly(1, 2);
            assertThat(callbacks.partsAfter(0, 2)).isEmpty();
            callbacks.beginCompletion(0);
            byte[] version = "original-version".getBytes(UTF_8);
            if (loseReplies) transport.loseNextMultipartReply();
            loss.arm();
            callbacks.recordCompletion(0, upload, version, "original-etag".getBytes(UTF_8));
            assertThat(callbacks.load(0).verifiedSha256()).isEmpty();
            if (loseReplies) transport.loseNextMultipartReply();
            loss.arm();
            callbacks.recordVerified(0, "OSS".getBytes(UTF_8), target, version, size, digest);
            assertThat(callbacks.load(0).verifiedSha256()).isEqualTo(digest);
            if (loseReplies) {
                assertThat(transport.multipartCalls()).containsExactly("RESERVE", "BEGIN_INITIATION", "RECORD_UPLOAD",
                        "LOAD", "BEGIN_PART", "RECORD_PART", "LOAD", "PARTS_AFTER",
                        "RECORD_PART", "LOAD", "PARTS_AFTER", "BEGIN_PART", "RECORD_PART",
                        "PARTS_AFTER", "PARTS_AFTER", "BEGIN_COMPLETION", "RECORD_COMPLETION", "LOAD", "LOAD",
                        "RECORD_VERIFIED", "LOAD", "LOAD");
            }
            if (loseReplies) {
                int before = transport.multipartCalls().size();
                transport.loseNextMultipartRequest();
                assertThatThrownBy(() -> callbacks.recordCompletion(0, upload, "different-version".getBytes(UTF_8),
                        "original-etag".getBytes(UTF_8))).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("outcome unknown");
                assertThat(transport.multipartCalls().subList(before, before + 2))
                        .containsExactly("RECORD_COMPLETION", "LOAD");
            }
            var retained = fixture.journal().load(lease, 0, Instant.now());
            assertThat(retained.verification().orElseThrow().revision().versionId()).isEqualTo("original-version");
            assertThat(retained.verification().orElseThrow().observedSha256())
                    .isEqualTo(HexFormat.of().formatHex(digest));
            assertThat(fixture.acceptedPages()).isZero();
        }
    }
}
