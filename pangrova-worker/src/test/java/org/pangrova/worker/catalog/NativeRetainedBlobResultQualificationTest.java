package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.http.RetainedBlobResultProof;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeRetainedBlobResultQualificationTest {
    @Test
    void existingS3EnrollmentNeverImpliesOssQualification() {
        var enrollment = new NativeRetainedBlobResultQualification.Enrollment(
                "worker-1", "a".repeat(64), "b".repeat(64));
        org.assertj.core.api.Assertions.assertThat(enrollment.ossResultQualified()).isFalse();
    }

    @Test
    void providerEnrollmentRetainsIndependentEvidence() {
        var s3 = Optional.of("a".repeat(64));
        var oss = Optional.of("b".repeat(64));
        String inventory = "c".repeat(64);
        var enrollment = new NativeRetainedBlobResultQualification.Enrollment("worker-1", inventory, s3, oss);
        assertThat(enrollment.s3AcceptanceSha256()).isEqualTo(s3);
        assertThat(enrollment.ossAcceptanceSha256()).isEqualTo(oss);
        var ossOnly = new NativeRetainedBlobResultQualification.Enrollment(
                "worker-1", inventory, Optional.empty(), oss);
        assertThat(ossOnly.s3ResultQualified()).isFalse();
        assertThat(ossOnly.ossResultQualified()).isTrue();
        assertThatThrownBy(() -> new NativeRetainedBlobResultQualification.Enrollment(
                "worker-1", inventory, s3, s3)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsAnOriginalOwnerReplacedWhileItsProofWasInFlight(@TempDir Path directory) throws Exception {
        var process = ProcessIncarnationStore.open(directory);
        var fences = new WorkerAdmissionFences(process);
        fences.observeEpoch(1L);
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                .setOwnerIncarnation("incarnation").setFencingToken(1).build();
        String query = "original-read";
        fences.verifyExecution(query, owner);
        var request = TaskRequest.newBuilder().setDeadlineEpochMs(System.currentTimeMillis() + 30_000)
                .setAttempt(TaskAttemptId.newBuilder().setControlEpoch(1L).setQueryOrJobId(query)
                        .setExecutionOwner(owner)
                        .setWorkerExecutionIdentity(fences.currentOwner().workerExecutionIdentity().toProto()))
                .build();
        var proof = RetainedBlobResultProof.getDefaultInstance();
        var selection = RetainedBlobReadDetail.getDefaultInstance();
        var confirmations = new AtomicInteger();
        var qualification = new NativeRetainedBlobResultQualification(fences.currentOwner(), (task, detail) -> {
            assertThat(task).isSameAs(request);
            assertThat(detail).isSameAs(selection);
            if (confirmations.incrementAndGet() == 2) {
                fences.verifyExecution(query, owner.toBuilder().setOwnerIncarnation("replacement")
                        .setFencingToken(2).build());
            }
            return proof;
        });
        qualification.confirmCurrentProof(request, selection, proof);
        assertThatThrownBy(() -> qualification.confirmCurrentProof(request, selection, proof))
                .isInstanceOf(org.pangrova.worker.exception.ExecutionOwnerFenceException.class);
        assertThat(confirmations).hasValue(2);
    }
}
