package org.pangrova.coordinator.query;
import org.pangrova.parser.syntax.TimeTravelSqlClauses.Analysis;
import org.pangrova.query.runtime.QueryManager;

import org.pangrova.query.lifecycle.QueryStateMachine;

import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;

import org.pangrova.query.api.enums.QueryState;

import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.api.session.QuerySession;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Regression test for Task #186: validates that async query submission returns
 * RUNNING before the query finishes executing. The submit response must be
 * decoupled from full DAG execution — submit timeout covers only compilation
 * + initial dispatch, not the full query lifecycle.
 */
class QueryManagerAsyncSubmitTest {

    private QueryManager queryManager;
    private ExecutorService asyncExecutor;
    private CountDownLatch executionBlockLatch;
    private CountDownLatch executionStartedLatch;

    @BeforeEach
    void setUp() {
        executionBlockLatch = new CountDownLatch(1);
        executionStartedLatch = new CountDownLatch(1);
        asyncExecutor = Executors.newFixedThreadPool(4);

        QueryDispatcher slowDispatcher = new SlowQueryDispatcher(
                executionStartedLatch, executionBlockLatch);
        AsyncSubmitConfig asyncConfig = AsyncSubmitConfig.defaultEnabled();
        queryManager = new QueryManager(
                QueryManagerTestContexts.minimalAsync(
                        slowDispatcher, TestObservability.TRACING,
                        asyncConfig, asyncExecutor));
    }

    @AfterEach
    void tearDown() {
        executionBlockLatch.countDown(); // release any blocked threads
        asyncExecutor.shutdownNow();
    }

    @Test
    @DisplayName("async submit returns RUNNING before query execution completes")
    void asyncSubmitReturnsRunningBeforeExecutionCompletes() throws Exception {
        // Submit a query — the SlowQueryDispatcher will transition to RUNNING
        // quickly but then block for a long time simulating slow execution.
        long startMs = System.currentTimeMillis();
        QuerySubmissionResult response = queryManager.submitQuery(
                "async-test-1", "SELECT 1", testSession("async-test-1"));
        long elapsedMs = System.currentTimeMillis() - startMs;

        // Assert: submit returned within a bounded time (well before the 2s block)
        assertThat(elapsedMs)
                .as("Submit should return before execution completes (< 1000ms)")
                .isLessThan(1000L);

        // Assert: state is RUNNING (or beyond, if the fast dispatch completed)
        assertThat(response.state())
                .as("Submit response state should be RUNNING or terminal")
                .isIn(QueryState.RUNNING, QueryState.FINISHING, QueryState.FINISHED);

        // Assert: queryId is propagated correctly
        assertThat(response.queryId()).isEqualTo("async-test-1");

        // Assert: resultEndpoint is available
        assertThat(response.resultEndpoint()).isNotNull();
        assertThat(response.resultEndpoint().ticket()).contains("async-test-1");

        // The query should still be active (blocked in background)
        assertThat(queryManager.getActiveQueryCount()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void asyncReceiptReturnsWhilePlanningIsHeldAndObserverCancellationKeepsTheQuery() throws Exception {
        var entering = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var endpoint = new ResultEndpoint("localhost", 9090, "ticket-async-observer", "grpc");
        var dispatcher = new SlowQueryDispatcher(entering, release) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                    QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                entering.countDown();
                await(release);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.tryTransition(QueryState.RUNNING);
                sm.setResultEndpoint(endpoint);
                return CompletableFuture.completedFuture(new DispatchResult("localhost", "task-observer", endpoint));
            }
        };
        var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                dispatcher, TestObservability.TRACING, AsyncSubmitConfig.defaultEnabled(), asyncExecutor));
        var request = Executors.newSingleThreadExecutor();
        try {
            String queryId = "async-observer";
            var receipt = request.submit(() ->
                    manager.submitQueryAsync(queryId, "SELECT 1", testSession(queryId))).get(2, TimeUnit.SECONDS);
            assertThat(entering.await(5, TimeUnit.SECONDS)).isTrue();
            var disconnected = receipt.toCompletableFuture();
            assertThat(disconnected.cancel(false)).isTrue();
            var remaining = receipt.toCompletableFuture();
            assertThat(remaining).isNotDone();

            release.countDown();
            assertThat(remaining.get(5, TimeUnit.SECONDS).resultEndpoint()).isEqualTo(endpoint);
            assertThat(manager.getQueryState(queryId)).contains(QueryState.RUNNING);
        } finally {
            release.countDown();
            request.shutdownNow();
        }
    }

    @Test
    void privateWitnessChildCannotReuseParentIdentityOrBypassDurableTenantAdmission() {
        var now = java.time.Instant.now();
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "original-parent", "coordinator", "incarnation", 1, now, now.plusSeconds(60));
        var called = new java.util.concurrent.atomic.AtomicBoolean();
        org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedRead callback = (state, session) -> {
            called.set(true);
            return CompletableFuture.completedFuture(org.pangrova.query.lifecycle.QueryDispatchOutcome.none());
        };
        assertThatThrownBy(() -> queryManager.submitAdmittedQualityRead("original-parent", "PRIVATE WITNESS",
                testSession("original-parent"), anchor, callback)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> queryManager.submitAdmittedQualityRead("child-witness", "PRIVATE WITNESS",
                testSession("child-witness"), anchor, callback));
        assertThat(called).isFalse();
    }

    @Test
    void serverOwnedReadUsesNormalAdmissionAndPublishesOnlyItsRealDispatchOutcome() throws Exception {
        var endpoint = new ResultEndpoint("localhost", 9090, "training-range", "grpc");
        var entered = new CountDownLatch(1);
        var acknowledge = new CompletableFuture<org.pangrova.query.lifecycle.QueryDispatchOutcome>();
        String queryId = "training-read";
        var pending = queryManager.submitAdmittedRead(queryId, "TRAINING DATASET RANGE", testSession(queryId),
                (state, session) -> {
                    assertThat(queryManager.getStateMachine(queryId)).isSameAs(state);
                    assertThat(session.queryId()).isEqualTo(queryId);
                    assertThat(session.queryAuthority()).isPresent();
                    state.tryTransition(QueryState.PLANNING);
                    state.tryTransition(QueryState.SCHEDULING);
                    state.markReadOnlyTaskExecution();
                    state.tryTransition(QueryState.RUNNING);
                    entered.countDown();
                    return acknowledge;
                }).toCompletableFuture();
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(pending).isNotDone();
        assertThat(executionStartedLatch.getCount()).isEqualTo(1L);
        acknowledge.complete(org.pangrova.query.lifecycle.QueryDispatchOutcome.stream(endpoint));
        assertThat(pending.get(2, TimeUnit.SECONDS).resultEndpoint()).isEqualTo(endpoint);
        assertThat(queryManager.getQueryState(queryId)).contains(QueryState.RUNNING);
        queryManager.cancelQuery(queryId);
        assertThat(queryManager.getQueryState(queryId)).contains(QueryState.CANCELLED);
    }

    @Test
    void finishedDatasetTaskDoesNotPublishResultlessBeforeItsFlightAcknowledgement() throws Exception {
        var endpoint = new ResultEndpoint("localhost", 9090, "training-page", "grpc");
        var entered = new CountDownLatch(1);
        var ack = new CompletableFuture<org.pangrova.query.lifecycle.QueryDispatchOutcome>();
        String queryId = "native-dataset-page";
        var pending = queryManager.submitAdmittedRead(queryId, "DATASET PHYSICAL PAGE", testSession(queryId),
                (state, session) -> {
                    state.tryTransition(QueryState.PLANNING);
                    state.tryTransition(QueryState.SCHEDULING);
                    state.markReadOnlyTaskExecution();
                    state.requireStreamResultBeforeFinish();
                    entered.countDown();
                    return ack.thenApply(result -> {
                        state.tryTransition(QueryState.RUNNING);
                        return result;
                    });
                }).toCompletableFuture();
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        var state = queryManager.getStateMachine(queryId);
        queryManager.onAllTasksFinished(queryId);
        assertThat(pending).isNotDone();
        assertThat(state.status().disposition()).isEqualTo(org.pangrova.common.enums.ResultDisposition.PENDING);
        assertThat(state.getState()).isEqualTo(QueryState.SCHEDULING);

        ack.complete(org.pangrova.query.lifecycle.QueryDispatchOutcome.stream(endpoint));
        assertThat(pending.get(2, TimeUnit.SECONDS).resultEndpoint()).isEqualTo(endpoint);
        assertThat(state.terminalStateReady().get(2, TimeUnit.SECONDS)).isEqualTo(QueryState.FINISHED);
        assertThat(state.status().endpoint()).isEqualTo(endpoint);
    }

    @Test
    void recoveredReadPublishesOnlyAfterCommitAndDoesNotFinishBeforeTheStream() {
        var retry = recoveredRetry("recovered-stream");
        var claim = recoveryClaim(retry.session().queryId());
        var endpoint = new ResultEndpoint("localhost", 9090, "retained-partition", "grpc");
        var remoteCleanup = new java.util.concurrent.atomic.AtomicInteger();
        queryManager.setShuffleCleanupPending(grant -> {
            throw new AssertionError("Recovered reads must not invoke the fresh Shuffle seal");
        });
        var outcome = new CompletableFuture<Void>();
        var resultReady = new AtomicReference<java.util.function.Consumer<ResultEndpoint>>();
        var adopted = queryManager.continueRecoveredRead(claim, retry, (state, commit, ready) -> {
            assertThat(queryManager.getStateMachine(claim.executionId())).isNull();
            commit.run();
            assertThat(queryManager.getStateMachine(claim.executionId())).isSameAs(state);
            resultReady.set(ready);
            return outcome;
        }, grant -> {
            assertThat(grant).isEqualTo(claim);
            assertThat(queryManager.getStateMachine(claim.executionId()).getState()).isEqualTo(QueryState.FINISHED);
            remoteCleanup.incrementAndGet();
            return true;
        });
        assertThat(adopted.toCompletableFuture().join()).isTrue();
        assertThat(outcome).isNotDone();
        var state = queryManager.getStateMachine(claim.executionId());
        queryManager.onAllTasksFinished(claim.executionId());
        assertThat(state.getState()).isEqualTo(QueryState.SCHEDULING);
        assertThat(state.status().disposition()).isEqualTo(ResultDisposition.PENDING);
        resultReady.get().accept(endpoint);
        outcome.complete(null);
        assertThat(state.getState()).isEqualTo(QueryState.FINISHED);
        assertThat(state.status().endpoint()).isEqualTo(endpoint);
        assertThat(remoteCleanup.get()).isOne();
    }

    @Test
    void rejectedRecoveredReadNeverPublishesTheOriginalInTheLocalRegistry() {
        var retry = recoveredRetry("uncommitted-stream");
        var claim = recoveryClaim(retry.session().queryId());
        var attempted = queryManager.continueRecoveredRead(claim, retry, (state, commit, ready) ->
                CompletableFuture.failedFuture(new IllegalStateException("No durable issuance")), grant -> {
                    throw new AssertionError("Unissued read cannot clean inherited resources");
                });
        assertThatThrownBy(() -> attempted.toCompletableFuture().join()).hasRootCauseMessage("No durable issuance");
        assertThat(queryManager.getStateMachine(claim.executionId())).isNull();
        assertThat(queryManager.getActiveQueryCount()).isZero();
    }

    @Test
    void synchronousRecoveryLinkageFailureReleasesOnlyTheUnissuedLocalCandidate() {
        var retry = recoveredRetry("unlinked-stream");
        var claim = recoveryClaim(retry.session().queryId());
        var linkage = new LinkageError("Fixture dispatch linkage");
        var attempted = queryManager.continueRecoveredRead(claim, retry, (state, commit, ready) -> {
            throw linkage;
        }, grant -> {
            throw new AssertionError("Unissued read cannot clean inherited resources");
        });
        assertThatThrownBy(() -> attempted.toCompletableFuture().join()).hasCause(linkage);
        assertThat(queryManager.getStateMachine(claim.executionId())).isNull();
        assertThat(queryManager.getActiveQueryCount()).isZero();

        var retried = queryManager.continueRecoveredRead(claim, retry, (state, commit, ready) -> {
            commit.run();
            return CompletableFuture.completedFuture(null);
        }, grant -> true);
        assertThat(retried.toCompletableFuture().join()).isTrue();
        assertThat(queryManager.getStateMachine(claim.executionId())).isNotNull();
    }

    private static QueryManager.OrdinaryQueryRetry recoveredRetry(String id) {
        var identity = new org.pangrova.security.api.identity.UserIdentity("user", java.util.Set.of(),
                java.util.Map.of(), java.time.Instant.EPOCH);
        var request = new org.pangrova.query.api.journal.QueryAcceptanceRequest(
                "user", "0".repeat(64), "1".repeat(64));
        var accepted = org.pangrova.query.api.journal.QueryAcceptance.pending(request, id, 1000);
        return new QueryManager.OrdinaryQueryRetry(accepted, request, "SELECT 1",
                testSession(id).withUserIdentity(identity).withTenantId("tenant"));
    }

    private static org.pangrova.execution.api.ownership.ExecutionAnchor recoveryClaim(String queryId) {
        var now = java.time.Instant.now();
        return new org.pangrova.execution.api.ownership.ExecutionAnchor(
                queryId, "successor", "new", 2, now, now.plusSeconds(30));
    }

    @Test
    void serverOwnedWriteUsesNormalQueryOwnerAndWriteReadiness() throws Exception {
        var queryId = "original-input-write";
        var joined = new CompletableFuture<org.pangrova.query.lifecycle.QueryDispatchOutcome>();
        var owner = new AtomicReference<QueryStateMachine>();
        var pending = queryManager.submitAdmittedWrite(queryId, "INSERT PRIVATE ORIGINAL INPUT", testSession(queryId),
                (state, session) -> {
                    assertThat(queryManager.getStateMachine(queryId)).isSameAs(state);
                    assertThat(session.queryAuthority()).isPresent();
                    assertThat(session.queryId()).isEqualTo(queryId);
                    owner.set(state);
                    state.tryTransition(QueryState.PLANNING);
                    state.tryTransition(QueryState.SCHEDULING);
                    state.tryTransition(QueryState.RUNNING);
                    state.markWriteDispatchReady();
                    return joined;
                }).toCompletableFuture();
        var submitted = pending.get(2, TimeUnit.SECONDS);
        assertThat(submitted.queryId()).isEqualTo(queryId);
        assertThat(submitted.resultDisposition()).isEqualTo(ResultDisposition.PENDING);
        assertThat(executionStartedLatch.getCount()).isOne();
        var state = owner.get();
        state.markNoResult();
        state.tryTransition(QueryState.FINISHING);
        state.tryTransition(QueryState.FINISHED);
        joined.complete(org.pangrova.query.lifecycle.QueryDispatchOutcome.none());
        assertThat(queryManager.getQueryState(queryId)).contains(QueryState.FINISHED);
    }

    @Test
    void writeDispatchReturnsPendingBeforeLongCommit() throws Exception {
        CountDownLatch commit = new CountDownLatch(1);
        QueryDispatcher dispatcher = new SlowQueryDispatcher(new CountDownLatch(1), commit) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                                          QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.tryTransition(QueryState.RUNNING);
                sm.markWriteDispatchReady();
                await(commit);
                sm.tryTransition(QueryState.FINISHING);
                sm.tryTransition(QueryState.FINISHED);
                return CompletableFuture.completedFuture(null);
            }
        };
        QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                dispatcher, TestObservability.TRACING,
                new AsyncSubmitConfig(true, 200), asyncExecutor));

        try {
            QuerySubmissionResult response = manager.submitQuery(
                    "long-write", "INSERT INTO t VALUES (1)", testSession("long-write"));
            assertThat(response.state()).isEqualTo(org.pangrova.query.api.enums.QueryState.RUNNING);
            assertThat(response.resultDisposition()).isEqualTo(ResultDisposition.PENDING);
            assertThat(response.resultEndpoint()).isNull();
            assertThat(manager.getQueryState("long-write")).contains(QueryState.RUNNING);
        } finally {
            commit.countDown();
        }
    }

    @Test
    @DisplayName("async submit: query eventually reaches FINISHED after background execution completes")
    void asyncSubmitQueryEventuallyCompletes() throws Exception {
        QuerySubmissionResult response = queryManager.submitQuery(
                "async-test-2", "SELECT 2", testSession("async-test-2"));

        // Submit returned with RUNNING
        assertThat(response.state()).isIn(org.pangrova.query.api.enums.QueryState.RUNNING, org.pangrova.query.api.enums.QueryState.FINISHING, org.pangrova.query.api.enums.QueryState.FINISHED);

        // Release the execution block — simulate query completion
        executionBlockLatch.countDown();

        // Wait for the background execution to complete
        boolean completed = awaitQueryTerminal("async-test-2", 5000);
        assertThat(completed)
                .as("Query should reach terminal state after execution block is released")
                .isTrue();

        // State should now be FINISHED
        var finalState = queryManager.getQueryState("async-test-2");
        assertThat(finalState).isPresent();
        assertThat(finalState.get()).isEqualTo(QueryState.FINISHED);
    }

    @Test
    @DisplayName("async submit: submit timeout does not couple to execution timeout")
    void submitTimeoutIsDecoupledFromExecutionTimeout() throws Exception {
        // Create a manager with a very short submit timeout (200ms)
        // but execution that reaches RUNNING within 50ms
        ExecutorService shortTimeoutExecutor = Executors.newSingleThreadExecutor();
        try {
            CountDownLatch blockLatch = new CountDownLatch(1);
            CountDownLatch startLatch = new CountDownLatch(1);
            QueryDispatcher fastStartDispatcher = new SlowQueryDispatcher(
                    startLatch, blockLatch);
            AsyncSubmitConfig shortTimeout = new AsyncSubmitConfig(true, 200);
            QueryManager shortTimeoutManager = new QueryManager(
                    QueryManagerTestContexts.minimalAsync(
                            fastStartDispatcher, TestObservability.TRACING,
                            shortTimeout, shortTimeoutExecutor));

            // Should succeed — RUNNING is reached within the 200ms timeout
            QuerySubmissionResult response = shortTimeoutManager.submitQuery(
                    "timeout-test-1", "SELECT 1", testSession("timeout-test-1"));
            assertThat(response.state()).isIn(org.pangrova.query.api.enums.QueryState.RUNNING, org.pangrova.query.api.enums.QueryState.FINISHING, org.pangrova.query.api.enums.QueryState.FINISHED);

            blockLatch.countDown();
        } finally {
            shortTimeoutExecutor.shutdownNow();
        }
    }

    @Test
    @DisplayName("synchronous mode: submit blocks until full execution completes (backward compat)")
    void syncModeBlocksUntilCompletion() {
        // Build a manager with async DISABLED — legacy behavior
        CountDownLatch blockLatch = new CountDownLatch(1);
        CountDownLatch startLatch = new CountDownLatch(1);
        QueryDispatcher dispatcher = new SlowQueryDispatcher(startLatch, blockLatch);
        AsyncSubmitConfig syncConfig = AsyncSubmitConfig.disabled();
        ExecutorService syncExecutor = Executors.newSingleThreadExecutor();

        QueryManager syncManager = new QueryManager(
                QueryManagerTestContexts.minimalAsync(
                        dispatcher, TestObservability.TRACING,
                        syncConfig, syncExecutor));

        // With sync mode (disabled async), submit should block.
        // Release the latch immediately so the query completes.
        blockLatch.countDown();

        QuerySubmissionResult response = syncManager.submitQuery(
                "sync-test-1", "SELECT 1", testSession("sync-test-1"));

        // In sync mode, response should show terminal state
        assertThat(response.state()).isEqualTo(org.pangrova.query.api.enums.QueryState.FINISHED);

        syncExecutor.shutdownNow();
    }

    @Test
    @DisplayName("async submit: GET /state returns current state for in-flight query")
    void getStateReturnsRunningForInFlightQuery() throws Exception {
        queryManager.submitQuery(
                "state-test-1", "SELECT 1", testSession("state-test-1"));

        // Query is in-flight (blocked in background), state should be RUNNING
        var state = queryManager.getQueryState("state-test-1");
        assertThat(state).isPresent();
        assertThat(state.get()).isIn(
                QueryState.RUNNING,
                QueryState.FINISHING,
                QueryState.FINISHED);

        // ResultEndpoint should be available for polling clients
        var endpoint = queryManager.getResultEndpoint("state-test-1");
        assertThat(endpoint).isPresent();
    }

    @Test
    @DisplayName("publishing an endpoint before RUNNING does not return an intermediate state")
    void endpointAloneDoesNotCompleteAsyncSubmit() throws Exception {
        CountDownLatch endpointPublished = new CountDownLatch(1);
        CountDownLatch allowRunning = new CountDownLatch(1);
        QueryDispatcher dispatcher = new SlowQueryDispatcher(
                new CountDownLatch(1), new CountDownLatch(1)) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                                          QuerySession session) {
                var endpoint = new ResultEndpoint(
                        "localhost", 9090, "ticket-early", "grpc");
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.setResultEndpoint(endpoint);
                endpointPublished.countDown();
                await(allowRunning);
                sm.tryTransition(QueryState.RUNNING);
                return CompletableFuture.completedFuture(new DispatchResult("localhost", "task-early", endpoint));
            }
        };
        QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), asyncExecutor));
        ExecutorService submitter = Executors.newSingleThreadExecutor();
        try {
            Future<QuerySubmissionResult> submitted = submitter.submit(() ->
                    manager.submitQuery("endpoint-before-running", "SELECT 1",
                            testSession("endpoint-before-running")));
            assertThat(endpointPublished.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> submitted.get(200, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
            allowRunning.countDown();
            QuerySubmissionResult response = submitted.get(5, TimeUnit.SECONDS);
            assertThat(response.state()).isEqualTo(org.pangrova.query.api.enums.QueryState.RUNNING);
            assertThat(response.resultEndpoint()).isNotNull();
        } finally {
            allowRunning.countDown();
            submitter.shutdownNow();
        }
    }

    @Test
    @DisplayName("a RUNNING receipt retains its stream after the query finishes")
    void endpointPublishedBeforeTerminalRetainsStream() throws Exception {
        CountDownLatch allowTerminal = new CountDownLatch(1);
        CountDownLatch terminalReached = new CountDownLatch(1);
        CountDownLatch allowDispatchResult = new CountDownLatch(1);
        var endpoint = new ResultEndpoint("localhost", 9090, "ticket-ddl", "grpc");
        QueryDispatcher dispatcher = new SlowQueryDispatcher(
                new CountDownLatch(1), new CountDownLatch(1)) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                    QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.tryTransition(QueryState.RUNNING);
                sm.setResultEndpoint(endpoint);
                await(allowTerminal);
                sm.tryTransition(QueryState.FINISHING);
                sm.tryTransition(QueryState.FINISHED);
                terminalReached.countDown();
                await(allowDispatchResult);
                return CompletableFuture.completedFuture(null);
            }
        };
        QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), asyncExecutor));
        ExecutorService submitter = Executors.newSingleThreadExecutor();
        try {
            Future<QuerySubmissionResult> submitted = submitter.submit(() ->
                    manager.submitQuery("ddl-before-dispatch-result", "SHOW TABLES",
                            testSession("ddl-before-dispatch-result")));
            QuerySubmissionResult response = submitted.get(5, TimeUnit.SECONDS);
            assertThat(response.state()).isEqualTo(QueryState.RUNNING);
            assertThat(response.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            assertThat(response.resultEndpoint()).isEqualTo(endpoint);
            allowTerminal.countDown();
            assertThat(terminalReached.await(5, TimeUnit.SECONDS)).isTrue();
            allowDispatchResult.countDown();
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(manager.getQueryState("ddl-before-dispatch-result")).contains(QueryState.FINISHED);
                assertThat(manager.getResultEndpoint("ddl-before-dispatch-result")).contains(endpoint);
            });
        } finally {
            allowTerminal.countDown();
            allowDispatchResult.countDown();
            submitter.shutdownNow();
        }
    }

    @Test
    @DisplayName("a query that finishes before receipt construction still returns its stream")
    void terminalBeforeReceiptRetainsStream() {
        var endpoint = new ResultEndpoint("localhost", 9090, "ticket-fast-ddl", "grpc");
        var completion = new CompletableFuture<DispatchResult>();
        QueryDispatcher dispatcher = new SlowQueryDispatcher(
                new CountDownLatch(1), new CountDownLatch(1)) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                    QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.tryTransition(QueryState.RUNNING);
                sm.setResultEndpoint(endpoint);
                sm.tryTransition(QueryState.FINISHING);
                sm.tryTransition(QueryState.FINISHED);
                return completion;
            }
        };
        // Run dispatch publication inline, before the readiness observers are attached.
        // Its result callback is still held by the incomplete completion stage.
        ExecutorService directExecutor = com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService();
        String queryId = "ddl-terminal-before-receipt";
        try {
            QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                    dispatcher, TestObservability.TRACING,
                    AsyncSubmitConfig.defaultEnabled(), directExecutor));
            QuerySubmissionResult response = manager.submitQuery(queryId, "SHOW TABLES", testSession(queryId));
            assertThat(completion).isNotDone();
            assertThat(response.state()).isEqualTo(QueryState.FINISHED);
            assertThat(response.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            assertThat(response.resultEndpoint()).isEqualTo(endpoint);
            completion.complete(null);
            assertThat(manager.getQueryState(queryId)).contains(QueryState.FINISHED);
            assertThat(manager.getResultEndpoint(queryId)).contains(endpoint);
        } finally {
            completion.complete(null);
            directExecutor.shutdownNow();
        }
    }

    @Test
    @DisplayName("dispatch failure before endpoint is published propagates to submitter")
    void failedDispatchDoesNotReturnSuccessfulSubmit() {
        QueryDispatcher unavailable = new SlowQueryDispatcher(
                new CountDownLatch(1), new CountDownLatch(1)) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                                          QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.FAILED);
                throw new NoAvailableWorkerException();
            }
        };
        QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                unavailable, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), asyncExecutor));

        assertThatThrownBy(() -> manager.submitQuery(
                "no-worker", "SELECT 1", testSession("no-worker")))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThat(manager.getQueryState("no-worker"))
                .contains(QueryState.FAILED);
        assertThat(manager.getResultEndpoint("no-worker")).isEmpty();
    }

    @Test
    void realDispatcherFailureRetainsAdmissionUntilFailedStateIsPublished() {
        var dependencies = SlowQueryDispatcher.buildMinimalContext();
        try (var remote = (RemoteTaskDispatcher) dependencies.dispatcher()) {
            var dispatcher = new QueryDispatcher(dependencies, null, null);
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                    dispatcher, TestObservability.TRACING,
                    AsyncSubmitConfig.defaultEnabled(), asyncExecutor));
            String queryId = "real-dispatch-failure";

            assertThatThrownBy(() -> manager.submitQuery(queryId, "THIS IS NOT VALID SQL !!!",
                    new QuerySession(queryId, java.util.Map.of(),
                            new org.pangrova.security.api.identity.UserIdentity("test-user", java.util.Set.of("public"),
                                    java.util.Map.of(), java.time.Instant.EPOCH), "default", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                            new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                            java.util.Map.of(), false, java.util.OptionalLong.empty(),
                            java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())))
                    .isInstanceOf(org.pangrova.parser.api.exception.ParseException.class);
            assertThat(manager.getQueryState(queryId)).contains(QueryState.FAILED);
            assertThat(manager.getQueryError(queryId)).isPresent();
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
                // The minimal fixture has no production cleanup scheduler; drive its actual retry tick.
                manager.retryPendingTerminalCompletions();
                assertThat(manager.getActiveQueryCount()).isZero();
            });
        }
    }

    @Test
    void failureAfterWriteReadinessStillPublishesFailedState() {
        var failDispatch = new CountDownLatch(1);
        var executingState = new AtomicReference<QueryStateMachine>();
        var compiler = new SqlCompiler() {
            @Override
            public org.pangrova.planner.analysis.PlanResult compileForPolicyApplication(Analysis input) {
                var state = executingState.get();
                state.tryTransition(QueryState.SCHEDULING);
                state.tryTransition(QueryState.RUNNING);
                state.markNoResult();
                state.markWriteDispatchReady();
                await(failDispatch);
                throw new org.pangrova.security.api.exception.AccessDeniedException("publication permission revoked");
            }
        };
        var dependencies = SlowQueryDispatcher.buildMinimalContext(compiler);
        try (var remote = (RemoteTaskDispatcher) dependencies.dispatcher()) {
            var dispatcher = new QueryDispatcher(dependencies, null, null) {
                @Override
                public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql, QuerySession session) {
                    executingState.set(sm);
                    return super.executeAsync(sm, sql, session);
                }
            };
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                    dispatcher, TestObservability.TRACING,
                    AsyncSubmitConfig.defaultEnabled(), asyncExecutor));
            String queryId = "failure-after-readiness";
            var submitted = manager.submitQuery(queryId, "SELECT 1",
                    org.pangrova.coordinator.testinfra.SourceFreeQueryFixture.session(queryId));
            assertThat(submitted.state()).isEqualTo(org.pangrova.query.api.enums.QueryState.RUNNING);
            failDispatch.countDown();
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(manager.getQueryState(queryId)).contains(QueryState.FAILED);
                assertThat(manager.getQueryError(queryId).orElseThrow().errorCode()).isEqualTo("SECURITY-0002");
                assertThat(manager.getActiveQueryCount()).isZero();
            });
        } finally {
            failDispatch.countDown();
        }
    }

    @Test
    @DisplayName("terminal write failure wakes submit before endpoint timeout")
    void terminalFailurePreservesCommitErrorBeforeEndpointTimeout() throws Exception {
        CountDownLatch dispatched = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        QueryDispatcher dispatcher = new SlowQueryDispatcher(dispatched, blocked) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                                          QuerySession session) {
                sm.tryTransition(QueryState.PLANNING);
                sm.tryTransition(QueryState.SCHEDULING);
                sm.tryTransition(QueryState.RUNNING);
                dispatched.countDown();
                await(blocked);
                throw new IllegalStateException("dispatch should be interrupted");
            }
        };
        QueryManager manager = new QueryManager(QueryManagerTestContexts.minimalAsync(
                dispatcher, TestObservability.TRACING,
                new AsyncSubmitConfig(true, 5_000), asyncExecutor));
        ExecutorService submitter = Executors.newSingleThreadExecutor();
        try {
            Future<QuerySubmissionResult> submitted = submitter.submit(() ->
                    manager.submitQuery("write-commit-failed", "INSERT INTO t VALUES (1)",
                            testSession("write-commit-failed")));
            assertThat(dispatched.await(2, TimeUnit.SECONDS)).isTrue();
            manager.onTaskFailed("write-commit-failed", new QueryFailure(
                    "RUNTIME-0001", "CATALOG_COMMIT_FAILED", "catalog commit rejected"));
            assertThatThrownBy(() -> submitted.get(2, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("catalog commit rejected");
        } finally {
            blocked.countDown();
            submitter.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Test dispatch gate timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Test dispatch interrupted", e);
        }
    }

    // ── Helpers ──

    private boolean awaitQueryTerminal(String queryId, long timeoutMs) throws Exception {
        try {
            org.awaitility.Awaitility.await().pollInterval(java.time.Duration.ofMillis(20))
                    .atMost(java.time.Duration.ofMillis(timeoutMs))
                    .until(() -> queryManager.getQueryState(queryId).map(QueryManagerAsyncSubmitTest::isTerminal)
                            .orElse(false));
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException timeout) {
            return false;
        }
    }

    private static boolean isTerminal(QueryState state) {
        return state == QueryState.FINISHED
                || state == QueryState.FAILED
                || state == QueryState.CANCELLED;
    }

    private static QuerySession testSession(String queryId) {
        return new QuerySession(queryId, null, null, null, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    /**
     * A test QueryDispatcher that simulates a slow query: it transitions the state
     * machine to RUNNING quickly (setting a resultEndpoint), then blocks on a latch
     * before completing. This allows testing that async submit returns before
     * execution finishes.
     */
    static class SlowQueryDispatcher extends QueryDispatcher {

        private final CountDownLatch executionStartedLatch;
        private final CountDownLatch executionBlockLatch;

        SlowQueryDispatcher(CountDownLatch executionStartedLatch,
                            CountDownLatch executionBlockLatch) {
            super(buildMinimalContext(), null, null);
            this.executionStartedLatch = executionStartedLatch;
            this.executionBlockLatch = executionBlockLatch;
        }

        @Override
        public CompletionStage<DispatchResult> executeAsync(QueryStateMachine sm, String sql,
                                      QuerySession session) {
            // Set the result endpoint BEFORE transitioning to RUNNING — the async
            // listener fires on RUNNING and immediately reads the endpoint.
            ResultEndpoint endpoint = new ResultEndpoint(
                    "localhost", 9090,
                    "ticket-" + session.queryId(), "grpc");
            sm.setResultEndpoint(endpoint);

            // Simulate compile → schedule → dispatch transitions quickly
            sm.tryTransition(QueryState.PLANNING);
            sm.tryTransition(QueryState.SCHEDULING);
            sm.tryTransition(QueryState.RUNNING);

            // Signal that execution has started (RUNNING reached)
            executionStartedLatch.countDown();

            // Block here — simulating slow execution (DML commit, large scan, etc.)
            try {
                executionBlockLatch.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            // Complete the query
            sm.tryTransition(QueryState.FINISHING);
            sm.tryTransition(QueryState.FINISHED);

            return CompletableFuture.completedFuture(new DispatchResult("localhost",
                    "task-" + session.queryId(), endpoint));
        }

        @Override
        public Ownership acquireQueryOwnership(String queryId, String tenantId) {
            return new Ownership(true, java.util.OptionalLong.empty()); // always succeed in test
        }

        @Override
        public List<String> removeColumnNames(String queryId) {
            return List.of("col1");
        }

        @Override
        public boolean tryCleanupQuery(String queryId,
                org.pangrova.execution.api.ownership.ExecutionAnchor originalGrant) {
            return true;
        }

        @Override
        public void cancelDispatchedTasks(String queryId) {
            // no-op in test
        }

        static QueryDispatcherContext buildMinimalContext() {
            return buildMinimalContext(new SqlCompiler());
        }

        private static QueryDispatcherContext buildMinimalContext(SqlCompiler compiler) {
            TaskScheduler scheduler = new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty());
            return QueryDispatcherContext.withDefaults(
                    compiler, null, null, null,
                    new RemoteTaskDispatcher(
                            CircuitBreakerPolicy.noOp(),
                            TestObservability.TRACING),
                    scheduler,
                    new WorkerManager(20_000, 60_000,
                            new org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry()),
                    new CoordinatorTaskTracker(),
                    null, null, null, 0L);
        }
    }
}
