package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/** Borrows the store's already authorized transaction; implementations must not commit or close its connection. */
@Internal
public interface StageImportTransactionAuthority {
    void requireCurrent(Connection connection, StageImportManifest manifest, UserIdentity identity)
            throws SQLException;
    void requireAttempt(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt)
            throws SQLException;
    /** Exact pre-I/O scheduled issuance; old/private fixtures without it never enroll late receipt custody. */
    default Optional<StageImportAccess.OriginalIssuance> originalIssuance(Connection connection,
            StageImportManifest manifest, StageImportAccess.Attempt attempt) throws SQLException {
        return Optional.empty();
    }
    /** Returns the exact historical Worker issuance under the already authorized recovery transaction. */
    StageImportAccess.PredecessorIssuance predecessorIssuance(Connection connection,
            StageImportManifest manifest, StageImportAccess.Attempt predecessor) throws SQLException;

    /** Installations without an independently assembled read owner cannot observe its issuance. */
    default void requireFrozenReadIssuance(Connection connection, StageImportManifest manifest,
            StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
            ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Current frozen FILE read issuance is not established");
    }

    /** The genuine read owner claims once; a replay must not start another provider operation. */
    default void claimFrozenReadIssuance(Connection connection, StageImportManifest manifest,
            StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
            ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Original frozen FILE read cannot be claimed");
    }

    /** Rechecks only the exact live claim, after this transaction has reauthorized the original manifest owner. */
    default void requireClaimedFrozenRead(Connection connection, StageImportManifest manifest,
            StageImportStore.StageWriteIntent binding, StageImportAccess.FrozenReadIssue issue,
            ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Original frozen FILE read claim is not current");
    }

    /** Received via the original private Worker channel, with an independently verified complete roster. */
    default void recordFrozenReadback(Connection connection, StageImportManifest manifest,
            StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
            long verifiedBytes, ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Original frozen FILE readback cannot be recorded");
    }

    /** This records an exit only, using the original Worker claim and immutable issuance. */
    default void recordFrozenReadStoppedBeforeStorage(Connection connection, StageImportManifest manifest,
            StageImportStore.StageWriteIntent binding, StageImportAccess.FrozenReadIssue issue,
            ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Original frozen FILE stop receipt cannot be recorded");
    }

    /** The installed read owner reports joined storage and claim, not a successful read result. */
    default void recordFrozenReadStoppedAfterStorageJoined(Connection connection, StageImportManifest manifest,
            StageImportStore.StageWriteIntent binding, StageImportAccess.FrozenReadIssue issue,
            ExecutionAnchor anchor) throws SQLException {
        throw new AccessDeniedException("Original frozen FILE storage exit receipt cannot be recorded");
    }

    void requireVerified(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
            StageImportManifest.VerifiedCopy receipt) throws SQLException;
    Optional<StageImportAccess.JoinedExactPublication> requireJoined(Connection connection,
            StageImportManifest manifest, StageImportAccess.Attempt attempt, String sourceSha256,
            byte[] canonicalResult, boolean succeeded) throws SQLException;
    void requirePredecessorDrained(Connection connection, StageImportManifest manifest,
            StageImportAccess.Attempt predecessor, byte[] canonicalDrain) throws SQLException;
    /** Private composition may verify an actual frozen locator using its retained storage key registry. */
    default void requireExactIntent(Connection connection, StageImportStore.State state,
            StageImportStore.FrozenExactIntent intent, List<StageImportManifest.JoinedExactCopy> joined,
            UserIdentity identity,
            boolean initial) throws SQLException {
        throw new AccessDeniedException("Stage import exact source, ownership or authority is not established");
    }
    /** Proves the current official table is still at the original frozen base; it does not move that base. */
    default void requireCurrentFrozenWriteBase(Connection connection, StageImportManifest manifest,
            StageImportStore.StageWriteIntent binding, UserIdentity identity) throws SQLException {
        throw new AccessDeniedException("Stage import exact write base is not established");
    }

    /** Observes only the original accepted SQL and connector commit; may not change the Stage or file lifecycle. */
    default Optional<StageImportStore.SnapshotPublication> observeCommittedFrozenWrite(Connection connection,
            StageImportManifest manifest, StageImportStore.FrozenExactIntent frozen,
            List<StageImportManifest.JoinedExactCopy> joined, UserIdentity identity) throws SQLException {
        throw new AccessDeniedException("Stage import exact committed write is not established");
    }

    void requireBinding(Connection connection, StageImportStore.State state,
            StageImportStore.StageWriteIntent binding, UserIdentity identity) throws SQLException;
    void requireCommitted(Connection connection, StageImportStore.State state,
            StageImportStore.SnapshotPublication publication, UserIdentity identity) throws SQLException;
    void requireAborted(Connection connection, StageImportStore.State state, UserIdentity identity) throws SQLException;
}
