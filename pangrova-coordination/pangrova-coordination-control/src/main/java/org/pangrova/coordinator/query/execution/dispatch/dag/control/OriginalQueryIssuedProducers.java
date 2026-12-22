package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;

import java.util.HashSet;
import java.util.List;

/** Derives the selected producer cohort from immutable task issuance, never from the Shuffle receipt alone. */
record OriginalQueryIssuedProducers(ShuffleAttempt attempt, ShuffleExecutionOwner owner, int count) {

    /**
     * This initial recovery contract admits one non-speculative producer cohort. Any extra generation or
     * retry at this stage is ambiguous without a separately qualified physical winner proof.
     */
    static OriginalQueryIssuedProducers require(String queryId, int stage, List<TaskStateEvent> issued) {
        var partitions = new HashSet<Integer>();
        ShuffleAttempt original = null;
        ShuffleExecutionOwner owner = null;
        for (var row : issued) {
            if (row.stageId() != stage) continue;
            var identity = requireSealedProducer(queryId, row);
            var execution = identity.getExecutionOwner();
            var coordinate = new ShuffleAttempt(stage, identity.getPlanEpoch());
            var issuer = new ShuffleExecutionOwner(execution.getOwnerId(), execution.getOwnerIncarnation(),
                    execution.getFencingToken());
            if ((original != null && (!original.equals(coordinate) || !owner.equals(issuer)))
                    || !partitions.add(identity.getPartitionId())) {
                throw new IllegalArgumentException("Original Shuffle producers do not have one exact issued cohort");
            }
            original = coordinate;
            owner = issuer;
        }
        if (original == null || partitions.stream().anyMatch(p -> p < 0 || p >= partitions.size())) {
            throw new IllegalArgumentException("Original Shuffle producer partitions are not an exact contiguous set");
        }
        return new OriginalQueryIssuedProducers(original, owner, partitions.size());
    }

    private static org.pangrova.protocol.v2.TaskAttemptId requireSealedProducer(String queryId, TaskStateEvent row) {
        var issuance = row.issuance();
        if (!queryId.equals(row.queryId()) || issuance == null || issuance.physicalWrite() != null
                || issuance.drainIdentity() == null || !issuance.drainIdentity().remoteShuffle()) {
            throw new IllegalArgumentException("Expected an original issued read-only Shuffle producer");
        }
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(issuance.admissionSeal());
            CanonicalTaskAdmissionSeals.validate(seal, row.taskId());
            var identity = seal.getAttempt();
            var owner = identity.getExecutionOwner();
            if (!queryId.equals(identity.getQueryOrJobId()) || row.stageId() != identity.getStageId()
                    || !identity.hasWorkerExecutionIdentity()
                    || !row.context().coordinatorId().equals(owner.getOwnerId())
                    || !issuance.ownerIncarnation().equals(owner.getOwnerIncarnation())
                    || issuance.fencingToken() != owner.getFencingToken()
                    || !issuance.drainIdentity().attemptSha256().equals(
                            Sha256Digests.sha256Hex(identity.toByteArray()))) {
                throw new IllegalArgumentException("Original Shuffle producer differs from its exact admission seal");
            }
            return identity;
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Original Shuffle producer has an invalid admission seal", failure);
        }
    }
}
