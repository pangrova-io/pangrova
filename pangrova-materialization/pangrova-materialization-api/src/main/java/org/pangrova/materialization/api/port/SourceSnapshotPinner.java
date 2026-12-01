package org.pangrova.materialization.api.port;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.RefreshAttempt;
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

    /** The selected original retention authority for one attempt, before it is reserved. */
    enum RetentionMode { ATTEMPT_SOURCE_PINS, ORIGINAL_FULL_TARGET }

    /**
     * Selects the qualified original retention shape. An exact retained input must not
     * silently become an ordinary attempt-owned source pin.
     */
    RetentionMode selectRetention(RefreshAttempt attempt);

    /**
     * Acquires the one original durable FULL role after the attempt enters BUILDING.
     * Only the existing retained execution-drain/release authority can release it.
     */
    default MaterializationRetainedReadHolds.Acquired acquireOriginalFull(RefreshAttempt attempt) {
        throw MaterializationException.capabilityUnavailable("Original retained FULL acquisition is not qualified");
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
     * Plans the change set between two pinned snapshots of the same source.
     *
     * @param from base snapshot hold
     * @param to target snapshot hold
     * @param mode requested change-set mode
     * @return connector change-set plan
     */
    ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode);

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
