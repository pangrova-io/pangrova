package org.pangrova.worker.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerationTaskAdmissionTest {
    @Test
    void onlyTheSelectedWorkerAndOriginalLeasedRequestCanConsumeTheGenerationApproval() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var task = CanonicalTaskRequestTestFixture.builder("artifact-task:map", "artifact:" + "10".repeat(32),
                    1, 2, TaskKind.TASK_KIND_BACKGROUND_BUILD, new byte[] {8, 1});
            task.getAttemptBuilder().setWorkerExecutionIdentity(manager.workerExecutionIdentity().toProto());
            task.addOperatorBindingsBuilder().setPlanNodeId("map").getOutputArtifactBuilder()
                    .setWorkUnitId("page").setPublicationFencingToken(task.getAttempt().getFencingToken())
                    .setArtifactId("index").setGeneration("1").setArtifactType("VECTOR_INDEX");
            var raw = SubmitTaskRequest.from(task.build());
            var approval = SubmitTaskRequest.GENERATION_PREFIX.concat(ByteString.copyFromUtf8("selected"));
            var authority = new Selection(CanonicalTaskAdmissionSeals.create(task.build()), approval);
            manager.configureMetaTaskAdmission(authority);
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(raw, authority))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
            assertThatThrownBy(() -> manager.verifyTaskAdmission(task.build()))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
            var selected = SubmitTaskRequest.decode(raw.encode(approval));
            assertThat(manager.verifyNetworkAdmission(selected, authority)).isNotNull();
            var foreign = SubmitTaskRequest.decode(raw.encode(approval.concat(ByteString.copyFromUtf8("other"))));
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(foreign, authority))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
            var otherWorker = task.clone();
            otherWorker.getAttemptBuilder().getWorkerExecutionIdentityBuilder()
                    .setIncarnationId(java.util.UUID.randomUUID().toString());
            var misdirected = SubmitTaskRequest.decode(SubmitTaskRequest.from(otherWorker.build()).encode(approval));
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(misdirected, authority))
                    .isInstanceOf(org.pangrova.worker.exception.TaskAdmissionException.class)
                    .hasMessageContaining("Worker execution incarnation");
            task.getOperatorBindingsBuilder(0).getOutputArtifactBuilder().setWorkUnitId("different");
            var changed = SubmitTaskRequest.decode(SubmitTaskRequest.from(task.build()).encode(approval));
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(changed, authority))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
        }
    }

    private record Selection(TaskAdmissionSealRequest original, ByteString expected)
            implements TaskAdmissionAuthority.Generation {
        @Override
        public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
            throw new AssertionError("Generic selection cannot grant generation authority");
        }

        @Override
        public TaskAdmissionProof verifyGeneration(TaskAdmissionSealRequest seal, ByteString approval) {
            if (!original.equals(seal) || !expected.equals(approval)) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Foreign generation");
            }
            return new TaskAdmissionProof(seal.getAttempt().getControlEpoch(), Instant.now().plusSeconds(5));
        }
    }
}
