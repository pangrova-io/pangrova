package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.enums.SourceRetentionMode;
import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.exception.MaterializationException;

/**
 * Physical holds on exact source snapshots for one attempt.
 *
 * <p>The implementation resolves the connector that owns the source and
 * delegates to its {@code SourceProvider}. A provider that cannot pin the exact
 * planned snapshot must fail; it must never substitute the current snapshot.</p>
 *
 * <p>Both operations must be idempotent for the same pin owner so a retried
 * settlement or a recovery sweep can release an already-released hold.</p>
 */
@Experimental
public interface SourceSnapshotPinner {


    /**
     * Selects the qualified original retention shape. An exact retained input must not
     * silently become an ordinary attempt-owned source pin.
     */
    SourceRetentionMode selectRetention(RefreshAttempt attempt);

    /**
     * Acquires the one original durable FULL role after the attempt enters BUILDING.
     * Only the existing retained execution-drain/release authority can release it.
     */
    default MaterializationRetainedReadHolds.Acquired acquireOriginalFull(RefreshAttempt attempt) {
        throw MaterializationException.capabilityUnavailable("Original retained FULL acquisition is not qualified");
    }

    /** Acquires the complete retained interval from its original attempt and published input vector. */
    default MaterializationRetainedReadHolds.Acquired acquireOriginalInterval(
            RefreshAttempt attempt, Generation base, ReaderPin reader) {
        throw MaterializationException.capabilityUnavailable("Original retained interval acquisition is not qualified");
    }

    /**
     * Acquires the exact physical base hold needed by an affected-key refresh.
     * The hold is attempt-owned and released with the other ordinary pins.
     */
    default PinnedSource pinPublishedBase(RefreshAttempt attempt, Generation base) {
        throw MaterializationException.capabilityUnavailable("Published base pinning is not qualified");
    }

    /**
     * Acquires an exact snapshot hold.
     *
     * @param tenant tenant on whose behalf the source is read
     * @param source source table
     * @param expected exact snapshot observed while planning
     * @param pinOwner durable owner of the hold, normally the attempt id
     * @return the acquired hold, which must match every input exactly
     */
    PinnedSource pin(String tenant, SourceRef source, SourceSnapshotRef expected, String pinOwner);

    /**
     * Resolves optional original physical observation for one ordinary FULL target.
     *
     * @param attempt reserved ordinary full attempt
     * @return original observer selection, its owner and catalog deployment digest when supported
     */
    default java.util.Optional<OrdinaryHold> prepareOrdinaryHold(RefreshAttempt attempt) {
        return java.util.Optional.empty();
    }

    /** Positively observes the original selected physical hold through the provider. */
    default org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition
            acquireOrdinaryObservation(
                    org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection selected) {
        throw MaterializationException.capabilityUnavailable("Ordinary source observation is not qualified");
    }

    /** Positively observes that the original selected physical hold is absent after release. */
    default org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.ReleaseObservation
            observeOrdinaryRelease(
                    org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection selected) {
        throw MaterializationException.capabilityUnavailable("Ordinary source release observation is not qualified");
    }

    /** Original ordinary target observation identity and its exact owner. */
    record OrdinaryHold(PinnedSource intended,
            org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection selected,
            org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner owner,
            String catalogSha256) {
        public OrdinaryHold {
            java.util.Objects.requireNonNull(intended, "intended");
            java.util.Objects.requireNonNull(selected, "selected");
            java.util.Objects.requireNonNull(owner, "owner");
            if (!intended.equals(selected.intended())) {
                throw new IllegalArgumentException("Ordinary hold requires its original connector selection");
            }
            org.pangrova.common.crypto.Sha256Digests.requireSha256(catalogSha256, "catalogSha256");
        }
    }

    /**
     * Plans the change set between two pinned snapshots of the same source.
     *
     * @param from base snapshot hold
     * @param to target snapshot hold
     * @param mode requested change-set mode
     * @param alignment source-to-output mapping from the planned definition; keyed proofs use the source names
     * @return connector change-set plan
     */
    ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode, PartitionAlignment alignment);

    /**
     * Verifies the plan while both exact original snapshot holds remain active.
     *
     * @param from original held base endpoint
     * @param to original held target endpoint
     * @param plan plan to verify
     * @return change proof; callers must check {@link ChangeProof#complete()}
     */
    ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan);

    /**
     * Releases a hold previously returned by {@link #pin}.
     *
     * @param pinned hold to release
     */
    void unpin(PinnedSource pinned);
}
