package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bridges the provider's successful allocation/finalize callbacks to the original query journal. */
final class OriginalQueryShuffleEvidence implements ShuffleLifecycleEvidence {
    private final String queryId;
    private final String graphSha256;
    private final ShuffleExecutionOwner owner;
    private final Map<Integer, Integer> producerStagePartitions;
    private final Journal journal;

    OriginalQueryShuffleEvidence(String queryId, String graphSha256, ShuffleExecutionOwner owner,
            Map<Integer, Integer> producerStagePartitions, Journal journal) {
        if (queryId.isBlank() || !Sha256Digests.isSha256Hex(graphSha256) || producerStagePartitions.isEmpty()
                || producerStagePartitions.entrySet().stream().anyMatch(stage ->
                        stage.getKey() < 0 || stage.getValue() <= 0)) {
            throw new IllegalArgumentException("Original query requires a frozen shuffle producer scope");
        }
        this.queryId = queryId;
        this.graphSha256 = graphSha256;
        this.owner = Objects.requireNonNull(owner);
        this.producerStagePartitions = Map.copyOf(producerStagePartitions);
        this.journal = Objects.requireNonNull(journal);
    }

    @Override
    public Optional<Allocation> restoredAllocation(ShuffleRegistration registration) {
        // This observer is installed only during original admission, never by a recovery owner.
        return Optional.empty();
    }

    @Override
    public void registered(ShuffleRegistration registration, Allocation allocation,
            ShuffleExecutionOwner issuingOwner) {
        journal.recordRegistration(witness(registration, allocation, issuingOwner));
    }

    @Override
    public void finalized(ShuffleRegistration registration, Allocation allocation, ShuffleExecutionOwner issuingOwner,
            ShuffleCommitReceipt receipt, byte[] providerResponse) {
        journal.recordPublication(witness(registration, allocation, issuingOwner)
                .finalized(issuingOwner, receipt, providerResponse));
    }

    private LiveQueryShuffleWitness witness(
            ShuffleRegistration registration, Allocation allocation, ShuffleExecutionOwner issuingOwner) {
        if (!queryId.equals(registration.queryId()) || !owner.equals(issuingOwner)
                || !Objects.equals(producerStagePartitions.get(registration.stageId()), registration.numPartitions())) {
            throw new IllegalArgumentException("Shuffle callback is outside the frozen original query owner and graph");
        }
        return LiveQueryShuffleWitness.registered(graphSha256, registration, allocation, issuingOwner);
    }

    interface Journal {
        /** Persists the original owner/attempt/allocation before admitting producers. */
        void recordRegistration(LiveQueryShuffleWitness registration);

        /** Records only an exact previously persisted registration, under the same current owner. */
        void recordPublication(LiveQueryShuffleWitness.CommittedOriginal publication);
    }
}
