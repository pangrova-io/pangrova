package org.pangrova.persistence.query.api.state;

import java.util.Optional;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.Objects;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

/** Durable, capability-free checkpoint storage owned by the ordinary query admission journal. */
@Experimental
public interface LiveReadCheckpointJournal {
    int MAX_CHECKPOINT_BYTES = 65_536;
    int MAX_SHUFFLE_FACT_BYTES = 65_536;
    int MAX_ORIGINAL_ISSUANCES = 128;

    /**
     * Freezes the exact original checkpoint before any Worker task issues. Returns false for
     * a stale grant, a changed checkpoint, or a first write arriving after task issuance.
     * A true result records evidence only; it does not allow a successor to dispatch.
     */
    boolean freezeLiveReadCheckpoint(ExecutionAnchor owner, UUID eventId, byte[] checkpoint);

    /** Records an immutable attempt fact on the same admitted query; never transfers ownership. */
    boolean recordOriginalShuffle(ExecutionAnchor owner, UUID eventId, int stage, long epoch,
            byte[] registration, byte[] publication);

    /**
     * Observes the original checkpoint for a fresh authenticated request under its exact recovery claim.
     * This is a read, not proof of predecessor drain, result-stage nonissuance, or authority to dispatch.
     */
    Optional<Checkpoint> observeLiveReadCheckpoint(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry);

    /** Observes the exact result frontier, including a completed adaptive cohort where supported. */
    default Optional<Checkpoint> observeOriginalResultFrontier(
            ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry) {
        return observeLiveReadCheckpoint(claim, tenant, retry);
    }

    /** Reports only whether waiting briefly for an authenticated retry is worthwhile; grants nothing. */
    boolean mayAwaitOriginalReadRetry(ExecutionAnchor claim);

    /** Persists one exact capability-free read intent under the same live recovery claim and original admission. */
    boolean prepareRecoveredReadIntent(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, byte[] canonicalIntent);

    /** Reserves a capability-free compute layout only. It may not issue or reopen a stage. */
    default boolean reserveOriginalAdaptiveLayout(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] canonicalLayout) {
        return false;
    }

    /** Reopens a reserved layout under a fresh authenticated recovery claim; grants no execution authority. */
    default Optional<byte[]> reopenOriginalAdaptiveLayout(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) {
        return Optional.empty();
    }

    /** Reports whether an exact reserved layout is awaiting an authenticated retry; grants nothing. */
    default boolean mayAwaitOriginalAdaptiveRetry(ExecutionAnchor claim) {
        return false;
    }

    /** Persists the original bounded physical Shuffle grant scope before binding Worker capabilities. */
    default boolean reserveOriginalAdaptiveShuffleIntent(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] canonicalLayout, byte[] registration,
            byte[] canonicalIntent) {
        return false;
    }

    /** Atomically attaches the exact outgoing allocation and a complete, previously untouched compute cohort. */
    default boolean issueOriginalAdaptiveCompute(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, byte[] canonicalLayout, long generation, byte[] registration,
            List<TaskStateEvent> cohort) {
        return false;
    }

    /** Records a verified publication for the adaptive cohort's exact allocation under its issuing claim. */
    default boolean publishOriginalAdaptiveCompute(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            byte[] canonicalLayout, long generation, byte[] registration, byte[] verifiedPublication) {
        return false;
    }

    /** Atomically records only the previously untouched result cohort on the exact authenticated original read. */
    boolean issueRecoveredResult(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, int resultStage, List<TaskStateEvent> cohort);

    /** Retains exact physical exit evidence for an already issued, joined original result. */
    boolean retainJoinedResultExit(String executionId, String taskId, String incarnation, long fence,
            String attemptSha256, byte[] compactReceipt);

    /** Seals only a terminal result under the current claim after every exact Worker exit is retained. */
    RecoveredTaskDrainOutcome confirmJoinedResultDrains(ExecutionAnchor claim);

    record Checkpoint(UUID eventId, byte[] bytes, Map<ShuffleAttempt, ShuffleEvidence> shuffle,
            List<TaskStateEvent> originalIssuances, RecoveredTaskDrainOutcome observedDrain) {
        public Checkpoint {
            Objects.requireNonNull(eventId, "original acceptance event");
            Objects.requireNonNull(bytes, "original checkpoint");
            if (bytes.length == 0 || bytes.length > MAX_CHECKPOINT_BYTES) {
                throw new IllegalArgumentException("Invalid original checkpoint length");
            }
            bytes = bytes.clone();
            shuffle = Map.copyOf(shuffle);
            originalIssuances = List.copyOf(originalIssuances);
            Objects.requireNonNull(observedDrain, "observed predecessor drain");
            if (originalIssuances.size() > MAX_ORIGINAL_ISSUANCES) {
                throw new IllegalArgumentException("Too many original task issuances for live read recovery");
            }
        }

        /** Compares every fact used to prepare the original result without depending on array identity. */
        public boolean sameConfirmedEvidence(Checkpoint current) {
            if (current == null || observedDrain != RecoveredTaskDrainOutcome.CONFIRMED
                    || current.observedDrain != RecoveredTaskDrainOutcome.CONFIRMED
                    || !eventId.equals(current.eventId) || !java.util.Arrays.equals(bytes, current.bytes)
                    || !originalIssuances.equals(current.originalIssuances) || !shuffle.keySet().equals(
                            current.shuffle.keySet())) {
                return false;
            }
            return shuffle.entrySet().stream().allMatch(entry -> {
                var actual = current.shuffle.get(entry.getKey());
                return java.util.Arrays.equals(entry.getValue().registration, actual.registration)
                        && java.util.Arrays.equals(entry.getValue().publication, actual.publication);
            });
        }

        @Override public byte[] bytes() { return bytes.clone(); }
    }

    record ShuffleAttempt(int stage, long epoch) {
        public ShuffleAttempt {
            if (stage < 0 || epoch <= 0) throw new IllegalArgumentException("Invalid original shuffle attempt");
        }
    }

    record ShuffleEvidence(byte[] registration, byte[] publication) {
        public ShuffleEvidence {
            registration = copyFact(registration);
            publication = publication == null ? null : copyFact(publication);
        }

        @Override public byte[] registration() { return registration.clone(); }
        @Override public byte[] publication() { return publication == null ? null : publication.clone(); }

        private static byte[] copyFact(byte[] bytes) {
            if (bytes.length == 0 || bytes.length > MAX_SHUFFLE_FACT_BYTES) {
                throw new IllegalArgumentException("Invalid original shuffle fact length");
            }
            return bytes.clone();
        }
    }

}
