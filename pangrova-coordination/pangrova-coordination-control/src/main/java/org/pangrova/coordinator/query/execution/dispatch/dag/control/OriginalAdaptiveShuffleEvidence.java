package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.Optional;

/** The original single-stage allocation observer; no control or data grants are retained in the journal. */
final class OriginalAdaptiveShuffleEvidence implements ShuffleLifecycleEvidence {
    private final LiveReadCheckpointJournal journal;
    private final ExecutionAnchor claim;
    private final QueryAcceptanceRequest retry;
    private final String tenant;
    private final String graphSha256;
    private final byte[] layout;
    private final ShuffleRegistration expected;
    private LiveQueryShuffleWitness witness;

    OriginalAdaptiveShuffleEvidence(LiveReadCheckpointJournal journal, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, String graphSha256, byte[] layout, ShuffleRegistration expected) {
        this.journal = Objects.requireNonNull(journal);
        this.claim = Objects.requireNonNull(claim);
        this.retry = Objects.requireNonNull(retry);
        this.tenant = Objects.requireNonNull(tenant);
        this.graphSha256 = Objects.requireNonNull(graphSha256);
        this.layout = layout.clone();
        this.expected = Objects.requireNonNull(expected);
    }

    @Override
    public synchronized Optional<Allocation> restoredAllocation(ShuffleRegistration registration) {
        requireRegistration(registration);
        return Optional.ofNullable(witness).map(LiveQueryShuffleWitness::allocation);
    }

    @Override
    public synchronized void registered(ShuffleRegistration registration, Allocation allocation,
            ShuffleExecutionOwner issuingOwner) {
        requireRegistration(registration);
        if (!claim.ownerId().equals(issuingOwner.ownerId())
                || !claim.ownerIncarnation().equals(issuingOwner.ownerIncarnation())
                || claim.fencingToken() != issuingOwner.fencingToken()) {
            throw new IllegalStateException("Adaptive gather allocation changed its issuing owner");
        }
        var verified = LiveQueryShuffleWitness.registered(graphSha256, registration, allocation, issuingOwner);
        if (witness != null && !witness.equals(verified)) {
            throw new IllegalStateException("Adaptive gather cannot replace its allocated output");
        }
        witness = verified;
    }

    @Override
    public synchronized void finalized(ShuffleRegistration registration, Allocation allocation,
            ShuffleExecutionOwner issuingOwner, ShuffleCommitReceipt receipt, byte[] providerResponse) {
        requireRegistration(registration);
        var issued = Objects.requireNonNull(witness, "original adaptive allocation was not observed");
        if (!issued.allocation().equals(allocation)) {
            throw new IllegalStateException("Adaptive publication does not match its exact output allocation");
        }
        var committed = issued.finalized(issuingOwner, receipt, providerResponse);
        try {
            var sealed = CanonicalJsonMapper.writeValueAsBytes(issued);
            var proof = CanonicalJsonMapper.writeValueAsBytes(new OriginalQueryShuffleJournal.Commit(
                    committed.contentSha256(), committed.wireSha256()));
            if (!journal.publishOriginalAdaptiveCompute(claim, tenant, retry, layout, expected.planEpoch(),
                    sealed, proof)) {
                throw new IllegalStateException("Adaptive issuance did not accept the exact provider publication");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot serialize original adaptive provider proof", failure);
        }
    }

    synchronized Allocation originalAllocation() {
        return Objects.requireNonNull(witness, "adaptive output has not been registered").allocation();
    }

    private void requireRegistration(ShuffleRegistration actual) {
        if (!expected.queryId().equals(actual.queryId()) || expected.stageId() != actual.stageId()
                || expected.planEpoch() != actual.planEpoch() || expected.numPartitions() != actual.numPartitions()
                || expected.expectedProducerCount() != actual.expectedProducerCount()
                || expected.estimatedBytesPerPartition() != actual.estimatedBytesPerPartition()
                || expected.requireReplication() != actual.requireReplication()
                || !MessageDigest.isEqual(
                        expected.expectedProducerSetChecksum(), actual.expectedProducerSetChecksum())) {
            throw new IllegalArgumentException("Adaptive Shuffle registration is outside the original stage");
        }
    }
}
