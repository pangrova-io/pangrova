package org.pangrova.server.coordinator.bootstrap;

import java.util.Optional;

import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.persistence.query.api.lifecycle.ShuffleCleanupIntentStore;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

/** Owns execution grants and wires the remote cleanup authority before first dispatch. */
final class QueryDurableRecovery {

    private final HighAvailabilityCoordinationService coordination;
    private final ShuffleCleanupIntentStore shuffleCleanupIntents;
    private QueryDispatcher queryDispatcher;

    QueryDurableRecovery(ShuffleMode mode, Optional<ShuffleCleanupIntentStore> cleanup,
            HighAvailabilityCoordinationService coordination) {
        if ((mode == ShuffleMode.REMOTE) != cleanup.isPresent()) {
            throw new IllegalStateException("Only remote Shuffle requires its own Meta cleanup authority");
        }
        this.coordination = coordination;
        shuffleCleanupIntents = cleanup.orElse(null);
    }

    void installShuffleCleanup(QueryManager queryManager, QueryDispatcher dispatcher) {
        if (shuffleCleanupIntents == null) return;
        if (queryDispatcher != null) {
            throw new IllegalStateException("Remote Shuffle cleanup is already bound");
        }
        queryManager.setShuffleCleanupPending(shuffleCleanupIntents::markPending);
        dispatcher.setShuffleCleanupIntents(shuffleCleanupIntents);
        queryDispatcher = dispatcher;
    }

    ShuffleExecutionOwner resolveShuffleOwner(String queryId) {
        if (coordination == null) {
            throw new IllegalStateException("shuffle execution authority is not initialized");
        }
        var anchor = coordination.requireExecutionAnchor(queryId);
        return new ShuffleExecutionOwner(
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
    }

    /** Seals and cleans only after the joined current result and its predecessors have all exited. */
    boolean cleanupJoinedResult(ExecutionAnchor claim,
            org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal journal) {
        if (shuffleCleanupIntents == null) {
            throw new IllegalStateException("Joined result cleanup requires governed remote Shuffle");
        }
        return switch (journal.confirmJoinedResultDrains(claim)) {
            case CONFIRMED -> {
                cleanupProvenRemote(claim);
                yield true;
            }
            // The successor now holds the same frozen scope; no local cleanup may use a stale grant.
            case LOST_CLAIM -> true;
            default -> false;
        };
    }

    boolean releaseRecoveredQuery(ExecutionAnchor claim) {
        boolean remote = shuffleCleanupIntents != null;
        if (remote) cleanupProvenRemote(claim);
        return coordination.releaseDrainedRecoveryClaim(claim, remote);
    }

    private void cleanupProvenRemote(ExecutionAnchor claim) {
        if (shuffleCleanupIntents.prepareProvenRecovery(claim)) {
            var owner = new ShuffleExecutionOwner(claim.ownerId(), claim.ownerIncarnation(), claim.fencingToken());
            queryDispatcher.recoverShuffleCleanup(claim.executionId(), owner);
        }
    }
}
