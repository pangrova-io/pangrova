package org.pangrova.server.coordinator.bootstrap;

import javax.sql.DataSource;

import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.persistence.query.api.lifecycle.ShuffleCleanupIntentStore;
import org.pangrova.persistence.query.postgresql.shuffle.JdbcShuffleCleanupIntentStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcObservedWriteStaging;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

/** Owns durable shuffle cleanup and observed write staging, without selecting a commit authority. */
final class QueryDurableRecovery implements AutoCloseable {

    private final CoordinatorBootstrapConfig config;
    private final DataSource metadataDataSource;
    private final HighAvailabilityCoordinationService coordination;
    private ObservedWriteStagingRecovery observedStaging;

    private ShuffleCleanupIntentStore shuffleCleanupIntents;
    private QueryDispatcher queryDispatcher;

    QueryDurableRecovery(
            CoordinatorBootstrapConfig config,
            DataSource metadataDataSource,
            HighAvailabilityCoordinationService coordination) {
        this.config = config;
        this.metadataDataSource = metadataDataSource;
        this.coordination = coordination;
    }

    void installShuffleCleanup(QueryManager queryManager, QueryDispatcher dispatcher) {
        if (config.shuffleMode() != ShuffleMode.REMOTE) {
            return;
        }
        if (metadataDataSource == null) {
            throw new IllegalStateException(
                    "remote Shuffle requires shared PostgreSQL execution authority");
        }
        shuffleCleanupIntents = new JdbcShuffleCleanupIntentStore(metadataDataSource);
        queryManager.setShuffleCleanupPending(shuffleCleanupIntents::markPending);
        dispatcher.setShuffleCleanupIntents(shuffleCleanupIntents);
        queryDispatcher = dispatcher;
    }

    void startObservedStaging(CatalogRegistry catalog) {
        var jdbc = config.metadataJdbcConfig();
        if (catalog == null || metadataDataSource == null || jdbc == null) return;
        var journal = new JdbcObservedWriteStaging(metadataDataSource);
        observedStaging = new ObservedWriteStagingRecovery(journal, jdbc, config.coordinatorId(),
                entry -> WriteCommitComponentFactory.reclaimObservedStaging(catalog, entry));
        observedStaging.start();
    }

    @Override
    public void close() {
        if (observedStaging != null) observedStaging.close();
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
