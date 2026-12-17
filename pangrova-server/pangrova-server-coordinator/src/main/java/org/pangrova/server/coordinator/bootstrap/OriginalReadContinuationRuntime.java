package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;

import static org.pangrova.server.coordinator.bootstrap.RecoveredTaskDrainPoll.ContinuationOutcome;

record OriginalReadContinuationRuntime(QueryManager manager, QueryDispatcher dispatcher,
        QueryDurableRecovery cleanup, LiveReadCheckpointJournal journal,
        CatalogRegistry catalogs, RecoverableShuffleControl provider, CoordinatorOriginalResultRelease release)
        implements RecoveredTaskDrainPoll.OrdinaryReadContinuation {
    OriginalReadContinuationRuntime {
        Objects.requireNonNull(manager);
        Objects.requireNonNull(dispatcher);
        Objects.requireNonNull(cleanup);
        Objects.requireNonNull(journal);
        Objects.requireNonNull(catalogs);
        Objects.requireNonNull(provider);
        Objects.requireNonNull(release);
    }

    @Override public boolean mayAwaitRetry(ExecutionAnchor claim) {
        return journal.mayAwaitOriginalReadRetry(claim);
    }

    @Override public ContinuationOutcome visit(ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry) {
        final Optional<org.pangrova.coordinator.query.execution.dispatch.dag.control
                .RetainedQueryRecoveryPlanner.Prepared> plan;
        try {
            plan = dispatcher.prepareRecoveredOrdinaryOutput(claim, retry, journal, catalogs, provider);
        } catch (IOException waitingOnWitness) {
            return ContinuationOutcome.TEMPORARILY_UNAVAILABLE;
        }
        if (plan.isEmpty()) return ContinuationOutcome.UNSUPPORTED;
        var exact = plan.orElseThrow();
        try {
            var issued = manager.continueRecoveredRead(claim, retry, (state, committed, result) ->
                    dispatcher.continueOriginalResult(state, exact, release::supports, committed, endpoint -> {
                        var secure = org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;
                        if (!secure.value().equals(endpoint.protocol())) {
                            throw new IllegalStateException("Original result requires the qualified mutual-TLS stream");
                        }
                        result.accept(endpoint);
                    }),
                    owner -> cleanup.cleanupJoinedResult(owner, journal));
            // Entry uses the synchronous commit boundary, not the Worker ACK or end of the user stream.
            return issued.toCompletableFuture().getNow(false) ? ContinuationOutcome.STARTED
                    : ContinuationOutcome.TEMPORARILY_UNAVAILABLE;
        } catch (CompletionException unavailableOrUncertain) {
            // A transient or ambiguous admission may still own its journaled attempt. Never terminalize it here.
            return ContinuationOutcome.TEMPORARILY_UNAVAILABLE;
        }
    }
}
