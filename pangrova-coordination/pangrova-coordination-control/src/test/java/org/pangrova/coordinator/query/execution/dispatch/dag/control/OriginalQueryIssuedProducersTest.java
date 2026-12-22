package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalQueryIssuedProducersTest {
    @Test
    void actualAdmissionSealsDeterminePhysicalEpochAndContiguousProducerCount() {
        var first = issued("first", 0, 3, true);
        var second = issued("second", 1, 3, true);
        var result = OriginalQueryIssuedProducers.require("original", 2, List.of(second, first));
        assertThat(result.attempt()).isEqualTo(new ShuffleAttempt(2, 3));
        assertThat(result.owner()).isEqualTo(new ShuffleExecutionOwner("leader", "incarnation", 4));
        assertThat(result.count()).isEqualTo(2);
    }

    @Test
    void noAssumedProducerIsAddedOrSelectedWhenActualAttemptsDisagree() {
        var first = issued("first", 0, 3, true);
        var cohorts = List.of(
                List.of(first, issued("reissued", 0, 3, true)),
                List.of(first, issued("new-epoch", 1, 4, true)),
                List.of(first, issued("missing-middle", 2, 3, true)),
                List.of(first, issued("not-shuffle", 1, 3, false)));
        for (var cohort : cohorts) {
            assertThatThrownBy(() -> OriginalQueryIssuedProducers.require("original", 2, cohort))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    static TaskStateEvent issued(String id, int part, long epoch, boolean shuffle) {
        return issued("original", 2, id, part, epoch, shuffle);
    }

    static TaskStateEvent issued(String query, int stage, String id, int part, long epoch, boolean shuffle) {
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                .setOwnerIncarnation("incarnation").setFencingToken(4);
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002");
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(query).setStageId(stage)
                .setPartitionId(part).setTaskId(id).setPlanEpoch(epoch).setFencingToken(4).setControlEpoch(1)
                .setExecutionOwner(owner).setWorkerExecutionIdentity(worker).build();
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[] {1}))
                .setDeadlineEpochMs(123).build();
        var fact = new TaskIssuance("worker", 8081, "incarnation", 4, seal.toByteArray(), null, null,
                new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(attempt.toByteArray()), shuffle));
        return new TaskStateEvent(JournalEventContext.create(100, "leader"), query, id, "worker",
                "SCHEDULED", stage, 0, fact);
    }
}
