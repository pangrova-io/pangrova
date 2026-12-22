package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShufflePublication;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;
import org.pangrova.shuffle.api.descriptor.ShuffleProviderDescriptor;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LiveQueryShuffleWitnessTest {
    private static final String QUERY = "frozen-sql";
    private static final int STAGE = 2;
    private static final long EPOCH = 3;
    private static final int PRODUCERS = 2;
    private static final String GRAPH = "a".repeat(64);
    private static final String MANIFEST = "c".repeat(64);
    private static final ShuffleExecutionOwner ORIGINAL = new ShuffleExecutionOwner("original", "boot", 5);

    @Test
    void recoveryKeepsExactAllocationRosterAndPublishedContent() {
        var registration = registration();
        var witness = LiveQueryShuffleWitness.registered(GRAPH, registration, allocation(), ORIGINAL);
        var receipt = receipt(witness.publication(), MANIFEST);
        var committed = witness.finalized(ORIGINAL, receipt, new byte[] {1, 2, 3});
        assertThat(committed.registration().graphSha256()).isEqualTo(GRAPH);
        committed.requireRecoveredReceipt(receipt);
        assertThatThrownBy(() -> committed.requireRecoveredReceipt(receipt(witness.publication(), "d".repeat(64))))
                .hasMessageContaining("content differs");
        var changedEpoch = new ShufflePublication(QUERY, STAGE, EPOCH + 1, witness.allocation().shuffleId());
        assertThatThrownBy(() -> committed.requireRecoveredReceipt(receipt(changedEpoch, MANIFEST)))
                .hasMessageContaining("original allocation or roster");
    }

    @Test
    void finalizationCannotUseAnotherOwnerOrAnUnprovenProducerRoster() {
        var witness = LiveQueryShuffleWitness.registered(GRAPH, registration(), allocation(), ORIGINAL);
        var successor = new ShuffleExecutionOwner("original", "replacement", 6);
        assertThatThrownBy(() -> witness.finalized(successor, receipt(witness.publication(), MANIFEST), new byte[] {1}))
                .hasMessageContaining("exact issuing owner");
        var missingRoster = new ShuffleRegistration(QUERY, STAGE, 1, 0, false, EPOCH, PRODUCERS, new byte[32]);
        assertThatThrownBy(() -> LiveQueryShuffleWitness.registered(GRAPH, missingRoster, allocation(), ORIGINAL))
                .hasMessageContaining("physical producer roster");
    }

    @Test
    void originalProviderCallbacksSendOnlyFrozenGraphEvidenceToTheJournal() {
        var registrations = new ArrayList<LiveQueryShuffleWitness>();
        var publications = new ArrayList<LiveQueryShuffleWitness.CommittedOriginal>();
        var evidence = new OriginalQueryShuffleEvidence(QUERY, GRAPH, ORIGINAL, Map.of(STAGE, 1),
                new OriginalQueryShuffleEvidence.Journal() {
                    @Override
                    public void recordRegistration(LiveQueryShuffleWitness witness) {
                        registrations.add(witness);
                    }

                    @Override
                    public void recordPublication(LiveQueryShuffleWitness.CommittedOriginal publication) {
                        assertThat(registrations).containsExactly(publication.registration());
                        publications.add(publication);
                    }
                });
        var registration = registration();
        var allocation = allocation();
        assertThat(evidence.restoredAllocation(registration)).isEmpty();
        evidence.registered(registration, allocation, ORIGINAL);
        var expected = registrations.get(0);
        var wrongOwner = new ShuffleExecutionOwner("original", "replacement", 6);
        assertThatThrownBy(() -> evidence.finalized(registration, allocation, wrongOwner,
                receipt(expected.publication(), MANIFEST), new byte[] {1})).hasMessageContaining("frozen original");
        var wrongStage = new ShuffleRegistration(QUERY, STAGE + 1, 1, 0, false, EPOCH, PRODUCERS,
                ShuffleProducerSetChecksum.forContiguousPartitions(QUERY, STAGE + 1, EPOCH, PRODUCERS));
        assertThatThrownBy(() -> evidence.registered(wrongStage, allocation, ORIGINAL))
                .hasMessageContaining("frozen original");
        assertThat(publications).isEmpty();
        evidence.finalized(registration, allocation, ORIGINAL, receipt(expected.publication(), MANIFEST),
                new byte[] {1});
        assertThat(publications).hasSize(1);
    }

    @Test
    void fencedWriterReceivesTheSameRegistrationBytesForBothCallbacks() {
        var registration = LiveQueryShuffleWitness.registered(GRAPH, registration(), allocation(), ORIGINAL);
        var exactBytes = new ArrayList<byte[]>();
        var commits = new ArrayList<byte[]>();
        var journal = new OriginalQueryShuffleJournal((stage, epoch, bytes, commit) -> {
            assertThat(stage).isEqualTo(STAGE);
            assertThat(epoch).isEqualTo(EPOCH);
            exactBytes.add(bytes);
            commits.add(commit);
            return true;
        });
        journal.recordRegistration(registration);
        journal.recordPublication(registration.finalized(ORIGINAL,
                receipt(registration.publication(), MANIFEST), new byte[] {1}));
        assertThat(exactBytes).hasSize(2);
        assertThat(exactBytes.get(0)).containsExactly(exactBytes.get(1));
        assertThat(commits.get(0)).isNull();
        assertThat(commits.get(1)).isNotEmpty();
    }

    @Test
    void freshObservationMustContainTheCommittedOriginalAttemptAndItsExactFrozenQuery() throws Exception {
        var registration = LiveQueryShuffleWitness.registered(GRAPH, registration(), allocation(), ORIGINAL);
        var receipt = receipt(registration.publication(), MANIFEST);
        var finalized = registration.finalized(ORIGINAL, receipt, new byte[] {1, 2});
        var slot = new AtomicReference<ShuffleEvidence>();
        var writer = new OriginalQueryShuffleJournal((stage, epoch, bytes, commit) -> {
            slot.set(new ShuffleEvidence(bytes, commit));
            return true;
        });
        var frozen = new LiveQueryRecoveryCheckpoint(UUID.randomUUID(), 3,
                new SnapshotReadFence("lake.raw.source", 17, "original-publication", "1".repeat(64),
                        "2".repeat(64)), GRAPH, "3".repeat(64), 1, List.of(STAGE));
        var attempt = new ShuffleAttempt(STAGE, EPOCH);
        var cohort = new OriginalQueryIssuedProducers(attempt, ORIGINAL, PRODUCERS);
        var before = new Checkpoint(frozen.admissionEvent(), frozen.encode(), Map.of(), java.util.List.of(),
                RecoveredTaskDrainOutcome.CONFIRMED);
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.require(before, frozen, QUERY, cohort, 1)).hasMessageContaining("no finalization");
        writer.recordRegistration(registration);
        var pending = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(attempt, slot.get()), java.util.List.of(), RecoveredTaskDrainOutcome.CONFIRMED);
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.require(pending, frozen, QUERY, cohort, 1)).hasMessageContaining("no finalization");
        writer.recordPublication(finalized);
        var observed = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(attempt, slot.get()), java.util.List.of(), RecoveredTaskDrainOutcome.CONFIRMED);
        var actual = OriginalQueryShuffleReplay.require(observed, frozen, QUERY, cohort, 1);
        assertThat(actual).isEqualTo(finalized);
        actual.requireRecoveredReceipt(receipt);
        var wrongOwner = new ShuffleExecutionOwner("original", "successor", 6);
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.require(observed, frozen, QUERY,
                new OriginalQueryIssuedProducers(attempt, wrongOwner, PRODUCERS), 1)).hasMessageContaining("differs from the chosen original");
        var changed = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(new ShuffleAttempt(STAGE, EPOCH + 1), slot.get()), java.util.List.of(),
                RecoveredTaskDrainOutcome.CONFIRMED);
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.require(changed, frozen, QUERY,
                new OriginalQueryIssuedProducers(new ShuffleAttempt(STAGE, EPOCH + 1), ORIGINAL, PRODUCERS), 1))
                .hasMessageContaining("differs from the chosen original");
    }

    @Test
    void authorizedPathDerivesOriginalProducerPopulationFromTheObservedJournal() throws Exception {
        var request = new ShuffleRegistration("original", STAGE, 1, 0, false, EPOCH, PRODUCERS,
                ShuffleProducerSetChecksum.forContiguousPartitions("original", STAGE, EPOCH, PRODUCERS));
        var stored = LiveQueryShuffleWitness.registered(GRAPH, request, allocation(),
                new ShuffleExecutionOwner("leader", "incarnation", 4));
        var expected = stored.finalized(stored.issuingOwner(),
                new ShuffleCommitReceipt(stored.publication(), PRODUCERS, stored.producerSetSha256(),
                        Map.of(0, new ShuffleCommitReceipt.Partition(0, 12, 1, MANIFEST))), new byte[] {1});
        var slot = new AtomicReference<ShuffleEvidence>();
        new OriginalQueryShuffleJournal((stage, epoch, registered, finalized) -> {
            slot.set(new ShuffleEvidence(registered, finalized));
            return true;
        }).recordPublication(expected);
        var frozen = new LiveQueryRecoveryCheckpoint(UUID.randomUUID(), 3,
                new SnapshotReadFence("lake.raw.source", 17, "original-publication", "1".repeat(64),
                        "2".repeat(64)), GRAPH, "3".repeat(64), 1, List.of(STAGE));
        var original = List.of(OriginalQueryIssuedProducersTest.issued("first", 0, EPOCH, true),
                OriginalQueryIssuedProducersTest.issued("second", 1, EPOCH, true));
        var observed = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(new ShuffleAttempt(STAGE, EPOCH), slot.get()), original, RecoveredTaskDrainOutcome.CONFIRMED);
        var edge = new org.pangrova.planner.analysis.StageTransfer(STAGE, 3,
                org.pangrova.planner.enums.ShuffleType.HASH, List.of(0), "exact", 1,
                org.pangrova.protocol.v2.BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
        assertThat(OriginalQueryShuffleReplay.requireFromAdmission(observed, frozen, "original", edge))
                .isEqualTo(expected);
        var outputAlreadyIssued = new org.pangrova.query.api.journal.TaskStateEvent(original.get(0).context(),
                "original", "existing-result", "worker", "SCHEDULED", 3, 0);
        var notRecoverable = new Checkpoint(observed.eventId(), observed.bytes(), observed.shuffle(),
                List.of(original.get(0), original.get(1), outputAlreadyIssued), observed.observedDrain());
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.requireFromAdmission(
                notRecoverable, frozen, "original", edge)).hasMessageContaining("already issued");
    }

    private static ShuffleRegistration registration() {
        return new ShuffleRegistration(QUERY, STAGE, 1, 0, false, EPOCH, PRODUCERS,
                ShuffleProducerSetChecksum.forContiguousPartitions(QUERY, STAGE, EPOCH, PRODUCERS));
    }

    private static Allocation allocation() {
        return new Allocation("registered-shuffle", ShuffleProviderDescriptor.of("pangrova", 1, new byte[] {1}));
    }

    private static ShuffleCommitReceipt receipt(ShufflePublication publication, String manifest) {
        return new ShuffleCommitReceipt(publication, PRODUCERS,
                HexFormat.of().formatHex(registration().expectedProducerSetChecksum()),
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 12, 1, manifest)));
    }
}
