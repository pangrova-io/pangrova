package org.pangrova.worker.http.endpoint;

import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.http.TaskSubmitAck;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.enums.ControlEpochFenceReason;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.ControlEpochFenceException;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Meta mode verifies the exact original canonical task before any admission side effect. */
class TaskResourceMetaAdmissionTest {

    @Test
    void metaProofAdmitsExactTaskAndBindsReturnedControlEpoch() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(7L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            try (var resource = resource(manager, authority)) {
                assertThatThrownBy(() -> manager.verifyControlEpochForAdmission(7L))
                        .isInstanceOf(ControlEpochFenceException.class)
                        .extracting(error -> ((ControlEpochFenceException) error).reason())
                        .isEqualTo(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY);
                var request = request(manager, "meta-task", "meta-query", 7L);

                try (var response = submit(resource, request)) {
                    assertThat(response.getStatus()).isEqualTo(200);
                    var ack = TaskSubmitAck.parseFrom((byte[]) response.getEntity());
                    assertThat(ack.getAdmitted().getTaskId()).isEqualTo("meta-task");
                }

                assertThat(authority.calls).isEqualTo(1);
                assertThat(authority.seal)
                        .isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest()));
                assertThat(manager.resolveWorkerTaskId("meta-task")).isNotNull();
                assertThatCode(() -> manager.verifyControlEpochForAdmission(7L))
                        .doesNotThrowAnyException();
                assertThatThrownBy(() -> manager.verifyControlEpochForAdmission(6L))
                        .isInstanceOf(ControlEpochFenceException.class)
                        .extracting(error -> ((ControlEpochFenceException) error).reason())
                        .isEqualTo(ControlEpochFenceReason.EPOCH_MISMATCH);
            }
        }
    }

    @Test
    void foreignOriginalControlEpochIsRejectedWithoutAdmission() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(8L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            try (var resource = resource(manager, authority)) {
                var request = request(manager, "foreign-epoch", "query-foreign", 7L);
                try (var response = submit(resource, request)) {
                    assertThat(response.getStatus()).isEqualTo(409);
                    assertRejected(response, "foreign original control epoch");
                }
                assertThat(authority.calls).isEqualTo(1);
                assertThat(manager.resolveWorkerTaskId("foreign-epoch")).isNull();
            }
        }
    }

    @Test
    void deniedMetaSelectionFailsClosedAsConflict() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(new TaskAdmissionProof(
                    7L, Instant.now().plusSeconds(30)));
            authority.failure = new TaskAdmissionAuthorityException(
                    TaskAdmissionAuthorityReason.DENIED,
                    "Original selected Worker task authority unavailable");
            manager.configureMetaTaskAdmission(authority);
            try (var resource = resource(manager, authority)) {
                var request = request(manager, "denied-task", "query-denied", 7L);
                try (var response = submit(resource, request)) {
                    assertThat(response.getStatus()).isEqualTo(409);
                    assertRejected(response, "Original selected Worker task authority unavailable");
                }
                assertThat(manager.resolveWorkerTaskId("denied-task")).isNull();
            }
        }
    }

    @Test
    void unavailableOrExpiredMetaProofFailsClosedAsServiceUnavailable() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(new TaskAdmissionProof(
                    7L, Instant.now().plusSeconds(30)));
            authority.failure = new TaskAdmissionAuthorityException(
                    TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Meta task admission authority unavailable: UNAVAILABLE");
            manager.configureMetaTaskAdmission(authority);
            try (var resource = resource(manager, authority)) {
                var unavailable = request(manager, "unavailable-task", "query-unavailable", 7L);
                try (var response = submit(resource, unavailable)) {
                    assertThat(response.getStatus()).isEqualTo(503);
                    assertRejected(response, "authority unavailable");
                }
                assertThat(manager.resolveWorkerTaskId("unavailable-task")).isNull();

                authority.failure = null;
                authority.proof = new TaskAdmissionProof(7L, Instant.now().minusSeconds(1));
                var expired = request(manager, "expired-proof", "query-expired", 7L);
                try (var response = submit(resource, expired)) {
                    assertThat(response.getStatus()).isEqualTo(503);
                    assertRejected(response, "proof expired");
                }
                assertThat(manager.resolveWorkerTaskId("expired-proof")).isNull();
            }
        }
    }

    @Test
    void malformedCanonicalTaskIsRejectedBeforeAnyMetaCall() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(7L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            try (var resource = resource(manager, authority)) {
                var canonical = CanonicalTaskRequestTestFixture.builder(
                        "malformed-task", "query-malformed", 0, 0, TaskKind.TASK_KIND_READ,
                        "plan".getBytes(StandardCharsets.UTF_8))
                        .clearSubstraitPlanChecksum()
                        .build();
                var request = SubmitTaskRequest.from(canonical);
                try (var response = submit(resource, request)) {
                    assertThat(response.getStatus()).isEqualTo(400);
                    assertRejected(response, "checksum is invalid");
                }
                assertThat(authority.calls).isZero();
                assertThat(manager.resolveWorkerTaskId("malformed-task")).isNull();
            }
        }
    }

    @Test
    void missingTaskAdmissionAuthorityCannotBypassMetaMode() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(7L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            try (var resource = new TaskResource(
                    manager, TestExchangeTransport.INSTANCE, "127.0.0.1", 9090, null)) {
                var request = request(manager, "missing-authority", "query-missing", 7L);
                try (var response = submit(resource, request)) {
                    assertThat(response.getStatus()).isEqualTo(503);
                }
                assertThat(authority.calls).isZero();
                assertThat(manager.resolveWorkerTaskId("missing-authority")).isNull();
            }
        }
    }

    @Test
    void sharedSealAdmissionPathsRequireTheMetaProofInMetaMode() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(5L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            var seal = CanonicalTaskAdmissionSeals.create(
                    request(manager, "seal-task", "seal-query", 5L).taskRequest());

            manager.verifySealAdmission(seal);

            assertThat(authority.calls).isEqualTo(1);
            assertThat(authority.seal).isEqualTo(seal);
            assertThatCode(() -> manager.verifyControlEpochForAdmission(5L))
                    .doesNotThrowAnyException();

            authority.failure = new TaskAdmissionAuthorityException(
                    TaskAdmissionAuthorityReason.DENIED, "Original selected Worker task authority unavailable");
            assertThatThrownBy(() -> manager.verifySealAdmission(seal))
                    .isInstanceOf(TaskAdmissionAuthorityException.class)
                    .extracting(error -> ((TaskAdmissionAuthorityException) error).reason())
                    .isEqualTo(TaskAdmissionAuthorityReason.DENIED);
        }
    }

    @Test
    void directSubmissionAlsoRequiresTheConfiguredMetaProof() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var authority = new RecordingAuthority(
                    new TaskAdmissionProof(3L, Instant.now().plusSeconds(30)));
            manager.configureMetaTaskAdmission(authority);
            var request = request(manager, "direct-task", "query-direct", 3L);

            String id = manager.submitTask(SubmitTaskRequest.from(request.taskRequest()));

            assertThat(id).isNotBlank();
            assertThat(authority.calls).isEqualTo(1);
            assertThat(authority.seal)
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest()));
        }
    }

    private static SubmitTaskRequest request(
            TaskManager manager, String taskId, String queryId, long controlEpoch) {
        var template = CanonicalTaskRequestTestFixture.builder(
                taskId, queryId, 0, 0, TaskKind.TASK_KIND_READ,
                "plan".getBytes(StandardCharsets.UTF_8)).build();
        var canonical = template.toBuilder()
                .setAttempt(template.getAttempt().toBuilder()
                        .setWorkerExecutionIdentity(manager.workerExecutionIdentity().toProto())
                        .setControlEpoch(controlEpoch))
                .build();
        CanonicalTaskRequests.validateForAdmission(canonical);
        return SubmitTaskRequest.from(canonical);
    }

    private static Response submit(
            TaskResource resource, SubmitTaskRequest request) throws Exception {
        return resource.submitTask(new ByteArrayInputStream(request.encode()), null)
                .toCompletableFuture().join();
    }

    private static TaskResource resource(
            TaskManager manager, TaskAdmissionAuthority authority) {
        return new TaskResource(
                manager, TestExchangeTransport.INSTANCE, "127.0.0.1", 9090, null,
                new TaskResource.ResultTicketTransport("grpc", null), authority);
    }

    private static void assertRejected(Response response, String messageFragment) throws Exception {
        var ack = TaskSubmitAck.parseFrom((byte[]) response.getEntity());
        assertThat(ack.hasRejected()).isTrue();
        assertThat(ack.getRejected().getReason()).contains(messageFragment);
    }

    private static final class RecordingAuthority implements TaskAdmissionAuthority {
        private TaskAdmissionProof proof;
        private RuntimeException failure;
        private int calls;
        private TaskAdmissionSealRequest seal;

        private RecordingAuthority(TaskAdmissionProof proof) {
            this.proof = proof;
        }

        @Override
        public TaskAdmissionProof verify(TaskAdmissionSealRequest observed) {
            calls++;
            seal = observed;
            if (failure != null) {
                throw failure;
            }
            return proof;
        }
    }
}
