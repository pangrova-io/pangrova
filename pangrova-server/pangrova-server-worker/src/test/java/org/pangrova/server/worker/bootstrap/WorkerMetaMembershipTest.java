package org.pangrova.server.worker.bootstrap;

import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;

import static org.assertj.core.api.Assertions.assertThat;

/** Maps the selected Meta authority transport failures to Worker admission rejection categories. */
class WorkerMetaMembershipTest {

    @Test
    void permissionDeniedIsADenyWhileUnavailableAndDeadlineAreUnavailable() {
        assertThat(WorkerMetaMembership.authorityFailure(
                Status.PERMISSION_DENIED.withDescription("not selected").asRuntimeException()).reason())
                .isEqualTo(TaskAdmissionAuthorityReason.DENIED);
        assertThat(WorkerMetaMembership.authorityFailure(
                Status.UNAVAILABLE.withDescription("no quorum").asRuntimeException()).reason())
                .isEqualTo(TaskAdmissionAuthorityReason.UNAVAILABLE);
        assertThat(WorkerMetaMembership.authorityFailure(
                Status.DEADLINE_EXCEEDED.withDescription("deadline").asRuntimeException()).reason())
                .isEqualTo(TaskAdmissionAuthorityReason.UNAVAILABLE);
        assertThat(WorkerMetaMembership.authorityFailure(
                Status.DATA_LOSS.withDescription("malformed observation").asRuntimeException()).reason())
                .isEqualTo(TaskAdmissionAuthorityReason.UNAVAILABLE);
    }
}
