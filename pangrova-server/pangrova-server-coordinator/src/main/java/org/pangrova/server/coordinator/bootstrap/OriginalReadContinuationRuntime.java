package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.coordinator.bootstrap.enums.ReadContinuationOutcome;

import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

record OriginalReadContinuationRuntime(QueryManager manager, QueryDispatcher dispatcher,
        QueryDurableRecovery cleanup, LiveReadCheckpointJournal journal,
        CatalogRegistry catalogs, RecoverableShuffleControl provider, CoordinatorOriginalResultRelease release,
        Optional<CoordinatorOriginalAdaptiveRelease> adaptive, ScheduledExecutorService deadlines, Executor submit,
        MetaIcebergStageSplits splits, Optional<MetaIcebergNativeMembership> nativeProofReader)
        implements RecoveredTaskDrainPoll.OrdinaryReadContinuation {
    private static final long EXIT_RETRY_DELAY_MS = 50;
    private static final long MAX_EXIT_WAIT_SECONDS = 10;

    OriginalReadContinuationRuntime {
        Objects.requireNonNull(manager);
        Objects.requireNonNull(dispatcher);
        Objects.requireNonNull(cleanup);
        Objects.requireNonNull(journal);
        Objects.requireNonNull(catalogs);
        Objects.requireNonNull(provider);
        Objects.requireNonNull(release);
        Objects.requireNonNull(adaptive);
        Objects.requireNonNull(deadlines);
        Objects.requireNonNull(submit);
        Objects.requireNonNull(splits);
        Objects.requireNonNull(nativeProofReader);
        adaptive.ifPresent(qualified -> {
            if (!release.equals(qualified.output())) {
                throw new IllegalArgumentException("Adaptive handoff must use the same deployed output role");
            }
        });
    }

    @Override public boolean mayAwaitRetry(ExecutionAnchor claim) {
        return journal.mayAwaitOriginalReadRetry(claim)
                || adaptive.isPresent() && journal.mayAwaitOriginalAdaptiveRetry(claim);
    }

    @Override public ReadContinuationOutcome visit(ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry) {
        try {
            if (adaptive.isPresent()) {
                var candidate = dispatcher.prepareRecoveredAdaptiveCompute(claim, retry, journal, catalogs, provider);
                if (candidate.isPresent()) {
                    var exact = candidate.orElseThrow();
                    var role = adaptive.orElseThrow();
                    return attach(claim, retry, exact.inputs(), (state, committed, result) ->
                            dispatcher.continueOriginalCompute(state, exact, provider, role::supports, committed)
                                    .thenCompose(receipt -> continueAfterCompute(
                                            claim, retry, state, receipt, result)));
                }
            }
            var plan = dispatcher.prepareRecoveredOrdinaryOutput(claim, retry, journal, catalogs, provider);
            if (plan.isEmpty()) return ReadContinuationOutcome.UNSUPPORTED;
            return attach(claim, retry, plan.orElseThrow().inputs(), (state, committed, result) ->
                    dispatchResult(state, plan.orElseThrow(), committed, result));
        } catch (IOException waitingOnWitness) {
            return ReadContinuationOutcome.TEMPORARILY_UNAVAILABLE;
        } catch (CompletionException unavailableOrUncertain) {
            // A transient or ambiguous admission may still own its journaled attempt. Never terminalize it here.
            return ReadContinuationOutcome.TEMPORARILY_UNAVAILABLE;
        }
    }

    private ReadContinuationOutcome attach(ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry,
            RetainedQueryRecoveryPlanner.VerifiedInputs inputs, QueryManager.RecoveredReadDispatch dispatch) {
        if (inputs.sources().isEmpty() || inputs.sources().size() > 16
                || inputs.session().sqlSessionAdmission().isPresent()
                || !claim.executionId().equals(inputs.session().queryId())) return ReadContinuationOutcome.UNSUPPORTED;
        var evidence = MetaShuffleReadSet.recovered(inputs.producers(), inputs.sources().stream().map(source -> {
            var selected = source.relationAuthority().selected().orElseThrow();
            var verified = splits.prepareExchange(source, inputs.session(), nativeProofReader);
            return new MetaShuffleReadEvidence(selected, verified.target(), verified.input(), inputs.planSha256(),
                    verified.splits().stream().map(org.pangrova.coordinator.query.execution.split.QuerySplit::data).toList(),
                    Optional.empty());
        }).toList());
        var issued = manager.continueRecoveredRead(claim, retry, (state, committed, result) -> {
            state.bindJoinedReadPlan(evidence);
            return dispatch.dispatch(state, committed, result);
        }, owner -> cleanup.cleanupJoinedResult(owner, journal));
        // This synchronous boundary is durable issuance, not Worker ACK or end of the user stream.
        return issued.toCompletableFuture().getNow(false) ? ReadContinuationOutcome.STARTED
                : ReadContinuationOutcome.TEMPORARILY_UNAVAILABLE;
    }

    private java.util.concurrent.CompletionStage<DispatchResult> dispatchResult(QueryStateMachine state,
            RetainedQueryRecoveryPlanner.Prepared plan, Runnable committed, Consumer<ResultEndpoint> result) {
        return dispatcher.continueOriginalResult(state, plan, release::supports, committed, endpoint -> {
            var secure = org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;
            if (!secure.value().equals(endpoint.protocol())) {
                throw new IllegalStateException("Original result requires the qualified mutual-TLS stream");
            }
            result.accept(endpoint);
        });
    }

    private CompletableFuture<DispatchResult> continueAfterCompute(
            ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry,
            QueryStateMachine state, ShuffleCommitReceipt receipt, Consumer<ResultEndpoint> result) {
        var handoff = new CompletableFuture<DispatchResult>();
        long waitThrough = System.nanoTime() + TimeUnit.SECONDS.toNanos(MAX_EXIT_WAIT_SECONDS);
        advance(claim, retry, state, receipt, result, handoff, waitThrough, 0);
        return handoff;
    }

    private void advance(ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry, QueryStateMachine state,
            ShuffleCommitReceipt receipt, Consumer<ResultEndpoint> result, CompletableFuture<DispatchResult> handoff,
            long waitThrough, long delayMs) {
        try {
            deadlines.schedule(() -> {
                try {
                    submit.execute(() -> checkOriginalExit(claim, retry, state, receipt, result, handoff, waitThrough));
                } catch (RuntimeException rejected) {
                    handoff.completeExceptionally(rejected);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } catch (RuntimeException rejected) {
            handoff.completeExceptionally(rejected);
        }
    }

    private void checkOriginalExit(ExecutionAnchor claim, QueryManager.OrdinaryQueryRetry retry,
            QueryStateMachine state, ShuffleCommitReceipt receipt, Consumer<ResultEndpoint> result,
            CompletableFuture<DispatchResult> handoff,
            long waitThrough) {
        if (handoff.isDone()) return;
        try {
            var next = prepareOriginalExit(claim, state.isTerminal(), System.nanoTime(), waitThrough,
                    original -> dispatcher.prepareResultAfterRecoveredCompute(
                            original, retry, journal, catalogs, provider, receipt));
            if (next.isEmpty()) {
                // Native terminal report publication can persist the drain after the stage completion callback returns.
                advance(claim, retry, state, receipt, result, handoff, waitThrough, EXIT_RETRY_DELAY_MS);
                return;
            }
            // The same QueryStateMachine was registered by COMPUTE. Only the result issuance is newly journaled.
            dispatchResult(state, next.orElseThrow(), () -> { }, result).whenComplete((value, failure) -> {
                if (failure == null) handoff.complete(value);
                else handoff.completeExceptionally(failure);
            });
        } catch (IOException | RuntimeException | LinkageError failure) {
            handoff.completeExceptionally(failure);
        }
    }

    @FunctionalInterface
    interface OriginalOutputPreparation<T> {
        Optional<T> prepare(ExecutionAnchor original) throws IOException;
    }

    // The initial claim supplies identity, not a lease clock. Output preparation owns the live durable check.
    static <T> Optional<T> prepareOriginalExit(ExecutionAnchor original, boolean terminal,
            long nowNanos, long waitThrough, OriginalOutputPreparation<T> prepare) throws IOException {
        if (terminal || nowNanos - waitThrough >= 0) {
            throw new IllegalStateException("Original adaptive exit was not confirmed in time");
        }
        return prepare.prepare(original);
    }
}
