package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.LiveQueryShuffleWitness.CommittedOriginal;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;

/** Reads only the chosen producer attempt from an authenticated, fenced original-admission observation. */
final class OriginalQueryShuffleReplay {
    private OriginalQueryShuffleReplay() { }

    static CommittedOriginal requireFromAdmission(Checkpoint observed, LiveQueryRecoveryCheckpoint frozen,
            String queryId, StageTransfer edge) throws IOException {
        if (observed.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) {
            throw new IllegalStateException("Original query producer exits have not been confirmed");
        }
        if (!edge.requireComplete() || edge.downstreamStageId() != frozen.resultStage()
                || observed.originalIssuances().stream().anyMatch(t -> t.stageId() == frozen.resultStage())) {
            throw new IllegalStateException(
                    "Original result was already issued or is not a Shuffle consumer");
        }
        var cohort = OriginalQueryIssuedProducers.require(
                queryId, edge.upstreamStageId(), observed.originalIssuances());
        return require(observed, frozen, queryId, cohort, edge.partitionCount());
    }

    static CommittedOriginal require(Checkpoint observed, LiveQueryRecoveryCheckpoint frozen,
            String queryId, OriginalQueryIssuedProducers cohort, int partitionCount) throws IOException {
        var dispatched = cohort.attempt();
        int physicalProducers = cohort.count();
        if (!observed.eventId().equals(frozen.admissionEvent()) || !Arrays.equals(observed.bytes(), frozen.encode())) {
            throw new IllegalArgumentException("Shuffle evidence does not belong to the original read checkpoint");
        }
        var fact = observed.shuffle().get(dispatched);
        if (fact == null || fact.publication() == null) {
            throw new IllegalStateException("Original issued shuffle attempt has no finalization evidence");
        }
        var registration = exact(fact.registration(), LiveQueryShuffleWitness.class);
        var commit = exact(fact.publication(), OriginalQueryShuffleJournal.Commit.class);
        var publication = registration.publication();
        var roster = HexFormat.of().formatHex(ShuffleProducerSetChecksum.forContiguousPartitions(
                queryId, dispatched.stage(), dispatched.epoch(), physicalProducers));
        if (!registration.issuingOwner().equals(cohort.owner())
                || !registration.graphSha256().equals(frozen.graphSha256())
                || !queryId.equals(publication.queryId()) || publication.stageId() != dispatched.stage()
                || publication.generation() != dispatched.epoch() || registration.partitionCount() != partitionCount
                || registration.producerCount() != physicalProducers
                || !registration.producerSetSha256().equals(roster)) {
            throw new IllegalArgumentException("Shuffle evidence differs from the chosen original producer attempt");
        }
        return new CommittedOriginal(registration, commit.contentSha256(), commit.wireSha256());
    }

    static ShuffleCommitReceipt observeProvider(CommittedOriginal stored, ShuffleExecutionOwner current,
            RecoverableShuffleControl provider) {
        var original = stored.registration();
        var publication = original.publication();
        var registration = new ShuffleRegistration(publication.queryId(), publication.stageId(),
                original.partitionCount(), 0, false, publication.generation(), original.producerCount(),
                HexFormat.of().parseHex(original.producerSetSha256()));
        var read = provider.observeFinalized(
                publication, registration, original.allocation(), original.issuingOwner(), current);
        stored.requireRecoveredReceipt(read);
        return read;
    }

    private static <T> T exact(byte[] bytes, Class<T> type) throws IOException {
        T fact = CanonicalJsonMapper.readValue(bytes, type);
        if (fact == null || !Arrays.equals(bytes, CanonicalJsonMapper.writeValueAsBytes(fact))) {
            throw new IllegalArgumentException("Noncanonical original shuffle evidence");
        }
        return fact;
    }
}
