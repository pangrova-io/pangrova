package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.RetainedShuffleAttempt;
import org.pangrova.protocol.meta.v1.RetainedShuffleTask;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
class OriginalStageIssuanceBarrierIntegrationTest {
    private static final long ORIGINAL = 8;
    private static final String KEY = "9".repeat(64);
    private static final String QUERY = "issued-query";
    private static final UUID EVENT = UUID.randomUUID();
    private static final ByteString CHECKPOINT = ByteString.copyFromUtf8("{\"resultStage\":3,\"resultProducers\":[2]}");

    @Test
    void replacementMustPreserveEveryOriginalSealAndUseItsOwnProcessAndFence() throws Exception {
        var initial = ShuffleRecoveryEvidence.newBuilder().setCheckpoint(CHECKPOINT)
                .addTasks(issued("producer", 2, ORIGINAL)).build();
        var old = OriginalStageIssuanceBarrier.committedTasks(
                new ProcessMetaAuthority.Shuffle(ORIGINAL, EVENT, initial), QUERY);
        assertThat(old).extracting(OriginalStageIssuanceBarrier.Issuance::taskId).containsExactly("producer");
        var next = initial.toBuilder().addTasks(issued("replacement", 3, ORIGINAL + 1)).build();
        var committed = OriginalStageIssuanceBarrier.committedTasks(
                new ProcessMetaAuthority.Shuffle(ORIGINAL + 1, EVENT, next), QUERY);
        assertThat(committed.subList(0, old.size())).containsExactlyElementsOf(old);
        assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::taskId)
                .containsExactly("producer", "replacement");
        assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::ownerFence)
                .containsExactly(ORIGINAL, ORIGINAL + 1);
        assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                .containsExactly("producer-worker", "replacement-worker");
        assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::workerIncarnation)
                .doesNotHaveDuplicates();
        assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::canonicalSealSha256)
                .doesNotHaveDuplicates();
        assertThatThrownBy(() -> OriginalStageIssuanceBarrier.committedTasks(
                new ProcessMetaAuthority.Shuffle(ORIGINAL, EVENT, next), QUERY)).isInstanceOf(IllegalStateException.class);
        var corrupt = initial.toBuilder();
        corrupt.getTasksBuilder(0).setAttemptSha256(ByteString.copyFrom(new byte[32]));
        assertThatThrownBy(() -> OriginalStageIssuanceBarrier.committedTasks(
                new ProcessMetaAuthority.Shuffle(ORIGINAL, EVENT, corrupt.build()), QUERY))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void keyedBarrierRequiresTheOriginalCheckpointOwnerAndUntouchedStage(@TempDir Path directory) throws Exception {
        var admission = new ProcessMetaAuthority.Admission(QUERY, "coordinator", "original", ORIGINAL, EVENT, 1,
                KEY, "e".repeat(64), true);
        var history = new ProcessMetaAuthority.History(admission, Optional.of(false), "QUEUED", -1);
        var checkpoint = ShuffleRecoveryEvidence.newBuilder().setCheckpoint(CHECKPOINT).build();
        var proof = new ProcessMetaAuthority.Shuffle(ORIGINAL, EVENT, checkpoint);
        try (var barrier = new OriginalStageIssuanceBarrier(directory, KEY, false)) {
            assertThat(barrier.paused()).isFalse();
            var marker = directory.resolve("paused-" + Files.readString(directory.resolve("armed")).split(" ")[0]);
            Files.writeString(marker, QUERY + " " + EVENT + " 8 2");
            assertThatThrownBy(() -> barrier.verify(history, proof)).isInstanceOf(IllegalStateException.class);
            Files.writeString(marker, QUERY + " " + EVENT + " 8 3");
            assertThat(barrier.verify(history, proof)).isEqualTo(3);
            assertThatThrownBy(() -> barrier.verify(history, new ProcessMetaAuthority.Shuffle(9, EVENT, checkpoint)))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> barrier.verify(history,
                    new ProcessMetaAuthority.Shuffle(8, UUID.randomUUID(), checkpoint)))
                    .isInstanceOf(IllegalStateException.class);
        }
        try (var barrier = new OriginalStageIssuanceBarrier(directory, KEY, true)) {
            var marker = directory.resolve("paused-" + Files.readString(directory.resolve("armed")).split(" ")[0]);
            Files.writeString(marker, QUERY + " " + EVENT + " 8 2");
            assertThat(barrier.verify(history, proof)).isEqualTo(2);
            var allocated = checkpoint.toBuilder().addAllocations(RetainedShuffleAttempt.newBuilder().setStage(2)).build();
            assertThatThrownBy(() -> barrier.verify(history, new ProcessMetaAuthority.Shuffle(8, EVENT, allocated)))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    private static RetainedShuffleTask issued(String task, int stage, long fence) {
        var attempt = TaskAttemptId.newBuilder().setTaskId(task).setQueryOrJobId(QUERY).setStageId(stage)
                .setControlEpoch(1).setPlanEpoch(1).setFencingToken(1)
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("a05a1a01-a489-4f66-91f6-f8449be4aa3d")
                        .setIncarnationId(fence == ORIGINAL ? "a2c3087f-b79b-47a2-85ad-855ab12fd952"
                                : "72043306-b779-4e29-a10c-c19ec7c3b5f4"))
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process-" + fence).setFencingToken(fence)).build();
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(attempt.toByteArray())));
        var seal = TaskAdmissionSealRequest.newBuilder().setAttempt(attempt).setDeadlineEpochMs(1000)
                .setProtocol(CanonicalProtocolIdentity.current()).setCanonicalRequestChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(digest)).build();
        return RetainedShuffleTask.newBuilder().setAdmissionSeal(seal.toByteString()).setWorkerId(task + "-worker")
                .setEventId(digest.substring(0, 16)).setAttemptSha256(digest).build();
    }
}
