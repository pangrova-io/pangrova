package org.pangrova.coordinator.query;

import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.observability.sdk.tracing.otel.OtelTracingProvider;
import org.pangrova.persistence.query.api.enums.JournalAdmissionOutcome;
import org.pangrova.persistence.query.api.exception.JournalWriteException;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.exception.TenantQuotaExceededException;
import org.pangrova.security.tenant.QuotaChecker;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.testing.testkit.constants.TestObservability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryManagerDurableAcceptanceTest {
    private static final String KEY_DIGEST = "a".repeat(64);
    private static final String FINGERPRINT = "b".repeat(64);
    private static final String ORDINARY_SCOPE = "d".repeat(64);
    private static final String SESSION_SQL = "SET 'schema' = 'sales'";
    private static final SqlSessionState.Selection SELECTION =
            new SqlSessionState.Selection(new UUID(1, 2), 7);
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private final CountDownLatch releaseFirst = new CountDownLatch(1);
    private final CountDownLatch releaseSecond = new CountDownLatch(1);
    private final CountingDispatcher firstDispatcher = new CountingDispatcher(releaseFirst);
    private final CountingDispatcher secondDispatcher = new CountingDispatcher(releaseSecond);

    @AfterEach
    void tearDown() throws InterruptedException {
        releaseFirst.countDown();
        releaseSecond.countDown();
        executor.shutdownNow();
        assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void authenticatedHistoryReturnsItsCallbackResultOnlyAfterDurableAdmission() throws Exception {
        var journal = new SessionJournal(Projection.NONE);
        var manager = sessionManager(journal);
        var caller = session("q-history", "alice").withTenantId("tenant");
        var proof = new OrdinaryProof(caller.userIdentity());
        var request = new QueryAcceptanceRequest("alice", KEY_DIGEST, FINGERPRINT,
                routedWrite(FINGERPRINT).ownerEndpoint(), false);
        var calls = new AtomicInteger();
        org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedWrite enroll = (state, owner) -> {
            assertThat(journal.accepted).isNotNull();
            assertThat(state.journalGrant().executionId()).isEqualTo(owner.queryId());
            calls.incrementAndGet();
            state.markNoResult();
            state.toFinisher().run();
            return CompletableFuture.completedFuture(org.pangrova.query.lifecycle.QueryDispatchOutcome.none());
        };
        var action = QueryManager.RetainedHistoryAction.ENROLL;
        assertThatThrownBy(() -> manager.submitAuthenticatedHistory(action, caller,
                routedWrite(FINGERPRINT), proof, enroll)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.submitAuthenticatedHistory(QueryManager.RetainedHistoryAction.STAGE,
                caller, request, proof, enroll)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manager.submitAuthenticatedHistory(action, caller, request,
                new OrdinaryProof(session("q-history", "eve").userIdentity()), enroll))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(journal.prepared).isEmpty();
        var result = manager.submitAuthenticatedHistory(action, caller, request, proof, enroll)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(result.queryId()).isEqualTo("q-history");
        assertThat(result.state()).isEqualTo(QueryState.FINISHED);
        assertThat(journal.proof.orElseThrow()).isSameAs(proof);
        assertThat(journal.accepted.acceptance().requestFingerprint()).isEqualTo(ORDINARY_SCOPE);
        assertThat(calls).hasValue(1);
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void acceptedWriteExecutesOnlyTheOriginalClosureAndReplaysOnlyItsReceipt() throws Exception {
        var journal = new InMemoryQueryStateJournal();
        var first = manager(firstDispatcher, journal);
        var second = manager(secondDispatcher, journal);
        var observed = new CompletableFuture<String>();
        var calls = new AtomicInteger();
        org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedWrite write = (state, owner) -> {
            calls.incrementAndGet();
            observed.complete(owner.queryId());
            state.tryTransition(QueryState.PLANNING);
            state.markNoResult();
            state.toFinisher().run();
            return CompletableFuture.completedFuture(org.pangrova.query.lifecycle.QueryDispatchOutcome.none());
        };
        var receipt = first.submitAcceptedWrite("original", "PRIVATE WRITE",
                session("original", "alice").withTenantId("tenant"), routedWrite(FINGERPRINT), write)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(receipt.state()).isEqualTo(QueryState.QUEUED);
        assertThat(observed.get(5, TimeUnit.SECONDS)).isEqualTo("original");
        var replay = second.submitAcceptedWrite("duplicate", "PRIVATE WRITE",
                session("duplicate", "alice").withTenantId("tenant"), routedWrite(FINGERPRINT), write)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(replay).isEqualTo(receipt);
        assertThatThrownBy(() -> second.submitAcceptedWrite("conflict", "PRIVATE WRITE",
                session("conflict", "alice").withTenantId("tenant"), routedWrite("e".repeat(64)), write))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(() -> first.submitAcceptedWrite("foreign", "PRIVATE WRITE",
                session("foreign", "mallory").withTenantId("tenant"), routedWrite(FINGERPRINT), write))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> first.submitAcceptedWrite("unsigned", "PRIVATE WRITE",
                session("unsigned", "alice").withTenantId("tenant"), acceptance("alice", FINGERPRINT), write))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(firstDispatcher.calls).hasValue(0);
        assertThat(secondDispatcher.calls).hasValue(0);
        assertThat(calls).hasValue(1);
    }

    @Test
    void acceptedWriteRejectsTenantChangesAndSynchronousOwnersBeforeRecordingAcceptance() {
        var journal = new InMemoryQueryStateJournal();
        var base = QueryManagerTestContexts.minimalAsync(firstDispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, journal);
        var tenant = new Tenant("other", "Changed tenant", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, "fixture");
        var manager = new QueryManager(new QueryManagerContext(base.queryDispatcher(), base.tracingProvider(),
                base.metricsProvider(), (actor, usage) -> VerifiedTenant.resolved(
                        new ResolvedTenantContext(tenant, TenantRole.MEMBER), () -> {}),
                base.admission(), base.audit(), base.journal(), base.eventDispatcher(), base.asyncSubmitConfig(),
                base.asyncExecutor(), base.submitDeadlines(), base.traceContexts()));
        var caller = session("denied", "alice").withTenantId("tenant");
        org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedWrite write = (state, owner) -> {
            throw new AssertionError("Unadmitted write was dispatched");
        };
        assertThatThrownBy(() -> manager.submitAcceptedWrite("denied", "PRIVATE WRITE", caller,
                routedWrite(FINGERPRINT), write))
                .isInstanceOf(org.pangrova.query.api.exception.QueryRejectedException.class)
                .hasMessageContaining("original authenticated tenant");
        var sync = new QueryManager(QueryManagerTestContexts.minimal(secondDispatcher, TestObservability.TRACING,
                journal));
        assertThatThrownBy(() -> sync.submitAcceptedWrite("denied", "PRIVATE WRITE", caller,
                routedWrite(FINGERPRINT), write)).isInstanceOf(IllegalStateException.class);
        assertThat(journal.findAcceptance("alice", KEY_DIGEST)).isEmpty();
    }

    @Test
    void cancellationWhileQueuedCannotReissueAnAcceptedWrite() throws Exception {
        var queue = Executors.newSingleThreadExecutor();
        var release = new CountDownLatch(1);
        try {
            queue.submit(() -> release.await(10, TimeUnit.SECONDS));
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(firstDispatcher,
                    TestObservability.TRACING, AsyncSubmitConfig.defaultEnabled(), queue,
                    new InMemoryQueryStateJournal()));
            var calls = new AtomicInteger();
            org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedWrite write = (state, owner) -> {
                calls.incrementAndGet();
                throw new AssertionError("Cancelled write was dispatched");
            };
            var receipt = manager.submitAcceptedWrite("queued", "PRIVATE WRITE",
                    session("queued", "alice").withTenantId("tenant"), routedWrite(FINGERPRINT), write)
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(manager.cancelQuery(receipt.queryId())).isTrue();
            release.countDown();
            assertThat(manager.submitAcceptedWrite("replay", "PRIVATE WRITE",
                    session("replay", "alice").withTenantId("tenant"), routedWrite(FINGERPRINT), write)
                    .toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo(receipt);
            queue.submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(calls).hasValue(0);
            assertThat(firstDispatcher.calls).hasValue(0);
        } finally {
            release.countDown();
            queue.shutdownNow();
            assertThat(queue.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static QueryAcceptanceRequest routedWrite(String fingerprint) {
        return new QueryAcceptanceRequest("alice", KEY_DIGEST, fingerprint,
                new org.pangrova.common.client.query.QueryOwnerEndpoint("local", "incarnation", "host", 80, "ticket"));
    }

    @Test
    void acceptedWorkOutlivesTheReadinessDeadlineAndStillObeysTheQueryDeadline() throws Exception {
        var entered = new CountDownLatch(1);
        var work = new CompletableFuture<DispatchResult>();
        var dispatcher = new QueryManagerAsyncSubmitTest.SlowQueryDispatcher(entered, releaseFirst) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                    QuerySession session) {
                state.tryTransition(QueryState.PLANNING);
                entered.countDown();
                return work;
            }
        };
        var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher, TestObservability.TRACING,
                new AsyncSubmitConfig(true, 250), executor, new InMemoryQueryStateJournal()));
        try {
            var receipt = manager.submitQueryAsync("q-accepted", "SELECT 1", session("q-accepted", "alice"),
                    acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(receipt.state()).isEqualTo(QueryState.QUEUED);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

            // The second deadline is armed after the durable receipt on the same scheduler.
            var pending = manager.submitQueryAsync("q-unkeyed", "SELECT 1", session("q-unkeyed", "alice"));
            assertThatThrownBy(() -> pending.toCompletableFuture().get(5, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Result endpoint or write dispatch was not ready before submit timeout: q-unkeyed");
            assertThat(manager.getQueryState("q-accepted")).contains(QueryState.PLANNING);

            manager.timeoutQueriesCreatedBy(Instant.now(), Duration.ofMinutes(1));
            assertThat(manager.getQueryState("q-accepted")).contains(QueryState.FAILED);
        } finally {
            work.completeExceptionally(new IllegalStateException("test execution exited"));
        }
    }

    @Test
    void cancellingAnAcceptedQueuedQueryReleasesItsSlotWithoutStartingDispatch() throws Exception {
        var queue = Executors.newSingleThreadExecutor();
        var unblock = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var starts = new AtomicInteger();
        var dispatcher = new QueryDispatcher(QueryManagerAsyncSubmitTest.SlowQueryDispatcher.buildMinimalContext(),
                null, null) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                    QuerySession session) {
                starts.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            }
        };
        try {
            queue.submit(() -> {
                entered.countDown();
                return unblock.await(5, TimeUnit.SECONDS);
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var admission = new CountingAdmission();
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher,
                    TestObservability.TRACING, AsyncSubmitConfig.defaultEnabled(), queue,
                    new InMemoryQueryStateJournal(), admission));
            var receipt = manager.submitQueryAsync("q-queued", "SELECT 1", session("q-queued", "alice"),
                    acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertThat(receipt.state()).isEqualTo(QueryState.QUEUED);
            assertThat(manager.cancelQuery(receipt.queryId())).isTrue();
            assertThat(manager.getStateMachine(receipt.queryId()).status().drained()).isTrue();
            assertThat(admission.clusterReleases).hasValue(1);

            unblock.countDown();
            queue.submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(starts).hasValue(0);
        } finally {
            unblock.countDown();
            queue.shutdownNow();
            assertThat(queue.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void cancellationRetainsAcceptedDispatchOwnershipUntilItsCallbackExits() throws Exception {
        var entered = new CountDownLatch(1);
        var work = new CompletableFuture<DispatchResult>();
        var dispatcher = new QueryDispatcher(QueryManagerAsyncSubmitTest.SlowQueryDispatcher.buildMinimalContext(),
                null, null) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                    QuerySession session) {
                state.tryTransition(QueryState.PLANNING);
                entered.countDown();
                return work;
            }
        };
        var admission = new CountingAdmission();
        var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, new InMemoryQueryStateJournal(), admission));
        try {
            var receipt = manager.submitQueryAsync("q-running", "SELECT 1", session("q-running", "alice"),
                    acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(manager.cancelQuery(receipt.queryId())).isTrue();
            assertThat(manager.getStateMachine(receipt.queryId()).status().drained()).isFalse();
            assertThat(admission.clusterReleases).hasValue(0);

            work.cancel(false);
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(manager.getStateMachine(receipt.queryId()).status().drained()).isTrue();
                assertThat(admission.clusterReleases).hasValue(1);
            });
        } finally {
            work.cancel(false);
        }
    }

    @Test
    void saturatedDispatchQueueRetainsTheDurableReceiptAndReturnsTheSlot() throws Exception {
        var unblock = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var queue = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new SynchronousQueue<>());
        try {
            queue.submit(() -> {
                entered.countDown();
                return unblock.await(5, TimeUnit.SECONDS);
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var journal = new InMemoryQueryStateJournal();
            var admission = new CountingAdmission();
            var dispatcher = new QueryDispatcher(QueryManagerAsyncSubmitTest.SlowQueryDispatcher.buildMinimalContext(),
                    null, null);
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher,
                    TestObservability.TRACING, AsyncSubmitConfig.defaultEnabled(), queue, journal, admission));
            var receipt = manager.submitQueryAsync("q-overloaded", "SELECT 1", session("q-overloaded", "alice"),
                    acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertThat(receipt).isEqualTo(journal.findAcceptance("alice", KEY_DIGEST).orElseThrow().receipt());
            assertThat(manager.getQueryState(receipt.queryId())).contains(QueryState.FAILED);
            assertThat(manager.getQueryError(receipt.queryId()).orElseThrow().errorType())
                    .isEqualTo("ASYNC_SUBMIT_QUEUE_FULL");
            assertThat(manager.getStateMachine(receipt.queryId()).status().drained()).isTrue();
            assertThat(admission.clusterReleases).hasValue(1);
        } finally {
            unblock.countDown();
            queue.shutdownNow();
            assertThat(queue.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void durableReceiptEndsSubmitSpanWhileDispatchRetainsItsTraceContext() throws Exception {
        var dispatchTrace = new CompletableFuture<String>();
        var work = new CompletableFuture<DispatchResult>();
        var dispatcher = new QueryManagerAsyncSubmitTest.SlowQueryDispatcher(new CountDownLatch(1), releaseFirst) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                    QuerySession session) {
                state.tryTransition(QueryState.PLANNING);
                dispatchTrace.complete(io.opentelemetry.api.trace.Span.current().getSpanContext().getSpanId());
                return work;
            }
        };
        var submitSpanEnd = new CompletableFuture<String>();
        var observer = new SpanProcessor() {
            @Override
            public void onStart(Context parent, ReadWriteSpan span) {
            }

            @Override
            public boolean isStartRequired() {
                return false;
            }

            @Override
            public void onEnd(ReadableSpan span) {
                if ("query.submit".equals(span.getName())) {
                    submitSpanEnd.complete(span.getSpanContext().getSpanId());
                }
            }

            @Override
            public boolean isEndRequired() {
                return true;
            }
        };
        try (var sdk = SdkTracerProvider.builder()
                .setSampler(Sampler.alwaysOn()).addSpanProcessor(observer).build()) {
            var tracing = new OtelTracingProvider(sdk.get("durable-query-test"));
            var manager = new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher, tracing,
                    AsyncSubmitConfig.defaultEnabled(), executor, new InMemoryQueryStateJournal()));
            var receipt = manager.submitQueryAsync("q-trace", "SELECT 1", session("q-trace", "alice"),
                    acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertThat(receipt.state()).isEqualTo(QueryState.QUEUED);
            assertThat(submitSpanEnd).isCompleted();
            assertThat(dispatchTrace.get(5, TimeUnit.SECONDS)).isEqualTo(submitSpanEnd.join());
            assertThat(manager.getQueryState("q-trace")).contains(QueryState.PLANNING);
        } finally {
            work.completeExceptionally(new IllegalStateException("test execution exited"));
        }
    }

    @Test
    void sameKeyReplaysOriginalReceiptWithoutSecondDispatchAndPrincipalsAreIsolated() throws Exception {
        var journal = new InMemoryQueryStateJournal();
        var first = manager(firstDispatcher, journal);
        var second = manager(secondDispatcher, journal);
        var request = acceptance("alice", FINGERPRINT);

        QuerySubmissionResult original = first.submitQueryAsync("q-original", "SELECT 1",
                session("q-original", "alice"), request).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(firstDispatcher.started.await(5, TimeUnit.SECONDS)).isTrue();
        QuerySubmissionResult replay = second.submitQueryAsync("q-replay", "SELECT 1",
                session("q-replay", "alice"), request).toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertThat(original.queryId()).isEqualTo("q-original");
        assertThat(original.state().name()).isEqualTo("QUEUED");
        assertThat(original.resultDisposition().name()).isEqualTo("PENDING");
        assertThat(replay).isEqualTo(original);
        assertThat(secondDispatcher.calls).hasValue(0);
        assertThat(second.getStateMachine("q-replay")).isNull();
        assertThat(journal.findAcceptance("alice", KEY_DIGEST).orElseThrow().receipt()).isEqualTo(original);

        second.submitQueryAsync("q-bob", "SELECT 1", session("q-bob", "bob"),
                acceptance("bob", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(secondDispatcher.started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(secondDispatcher.calls).hasValue(1);
    }

    @Test
    void onlyAuthenticatedOrdinaryDuplicateCanOfferTheSameOriginalReadAfterCandidateRelease() throws Exception {
        var journal = new InMemoryQueryStateJournal();
        var first = manager(firstDispatcher, journal);
        var second = manager(secondDispatcher, journal);
        var key = acceptance("alice", FINGERPRINT);
        var original = first.submitAuthenticatedQueryAsync("q-original", "SELECT 1",
                session("q-original", "alice"), key, Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var observed = new java.util.concurrent.CopyOnWriteArrayList<QueryManager.OrdinaryQueryRetry>();
        second.bindOrdinaryRetryObserver(replay -> {
            assertThat(second.getStateMachine("q-http-retry")).isNull();
            observed.add(replay);
        });
        assertThat(second.submitQueryAsync("q-untrusted", "SELECT 1", session("q-untrusted", "alice"), key)
                .toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo(original);
        assertThat(observed).isEmpty();
        assertThat(second.submitAuthenticatedQueryAsync("q-http-retry", "SELECT 1",
                session("q-http-retry", "alice"), key, Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS))
                .isEqualTo(original);
        assertThat(observed).hasSize(1);
        assertThat(observed.get(0).original().receipt()).isEqualTo(original);
        assertThat(observed.get(0).session().queryId()).isEqualTo(original.queryId());
        assertThat(observed.get(0).request().ownerEndpoint()).isNull();
        assertThat(observed.get(0).sql()).isEqualTo("SELECT 1");
        assertThat(secondDispatcher.calls).hasValue(0);

        var atCapacity = manager(secondDispatcher, journal, new CountingAdmission(true));
        atCapacity.bindOrdinaryRetryObserver(observed::add);
        assertThat(atCapacity.submitAuthenticatedQueryAsync("q-full", "SELECT 1", session("q-full", "alice"),
                key, Optional.empty())
                .toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo(original);
        assertThat(observed).hasSize(2);
        assertThat(atCapacity.getStateMachine("q-full")).isNull();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void authenticatedOrdinaryBindsTheResolvedTenantAndProofOnceForAdmissionAndRetry() throws Exception {
        var journal = new SessionJournal(Projection.NONE);
        var manager = sessionManager(journal);
        var observed = new java.util.ArrayList<QueryManager.OrdinaryQueryRetry>();
        manager.bindOrdinaryRetryObserver(observed::add);
        var raw = acceptance("alice", FINGERPRINT);
        var initial = session("unassigned", "alice");
        var proof = new OrdinaryProof(initial.userIdentity());

        var original = manager.submitAuthenticatedQueryAsync("q-first", "SELECT 1", initial, raw, Optional.of(proof))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(original.queryId()).isEqualTo("q-first");
        assertThat(journal.proof.orElseThrow()).isSameAs(proof);
        assertThat(journal.accepted.acceptance().requestFingerprint()).isEqualTo(ORDINARY_SCOPE);
        assertThat(journal.prepared).containsExactly("q-first");
        assertThat(secondDispatcher.started.await(5, TimeUnit.SECONDS)).isTrue();

        var fresh = new OrdinaryProof(initial.userIdentity());
        var replay = manager.submitAuthenticatedQueryAsync("q-retry", "SELECT 1", initial, raw, Optional.of(fresh))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(replay).isEqualTo(original);
        assertThat(journal.proof.orElseThrow()).isSameAs(fresh);
        assertThat(journal.prepared).containsExactly("q-first", "q-retry");
        assertThat(journal.recoverableReads).isEqualTo(2);
        assertThat(journal.ordinaryReads).isZero();
        assertThat(observed).singleElement().satisfies(retry -> {
            assertThat(retry.request().requestFingerprint()).isEqualTo(ORDINARY_SCOPE);
            assertThat(retry.session().queryId()).isEqualTo(original.queryId());
            assertThat(retry.session().tenantId()).isEqualTo("tenant");
        });
        assertThat(manager.getStateMachine("q-retry")).isNull();
        assertThat(secondDispatcher.calls).hasValue(1);
    }

    @Test
    void exactDurableReplayDoesNotAllocateAnExecutionEvenWhenTenantHasCapacity() throws Exception {
        var journal = new SessionJournal(Projection.REMOTE);
        var issued = new AtomicInteger();
        var dispatcher = new QueryManagerAsyncSubmitTest.SlowQueryDispatcher(new CountDownLatch(1), releaseFirst) {
            @Override public Ownership acquireLimitedQueryOwnership(String queryId, String tenant, int limit) {
                issued.incrementAndGet();
                throw new AssertionError("A retained receipt cannot consume a durable anchor");
            }
        };
        var manager = durableManager(journal, (user, usage) ->
                VerifiedTenant.durable("tenant", 3, () -> {}, () -> {}), dispatcher);
        var original = manager.submitAuthenticatedQueryAsync("retry", "SELECT 1", session("retry", "alice"),
                acceptance("alice", FINGERPRINT), Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(original.queryId()).isEqualTo("q-remote");
        assertThat(journal.ordinaryReads).isOne();
        assertThat(journal.ordinaryAdmissions).isZero();
        assertThat(manager.getStateMachine("retry")).isNull();
        assertThat(issued).hasValue(0);
    }

    @Test
    void ordinaryQuotaReplayUsesThePreparedAuthorityAndScopedFingerprint() throws Exception {
        var journal = new SessionJournal(Projection.REMOTE);
        var manager = sessionManager(journal);
        var observed = new java.util.ArrayList<QueryManager.OrdinaryQueryRetry>();
        manager.bindOrdinaryRetryObserver(observed::add);
        var replay = manager.submitAuthenticatedQueryAsync("q-full", "SELECT 1", session("q-full", "alice"),
                acceptance("alice", FINGERPRINT), Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(replay.queryId()).isEqualTo("q-remote");
        assertThat(journal.prepared).containsExactly("q-full");
        assertThat(journal.ordinaryReads).isOne();
        assertThat(journal.localReads).isZero();
        assertThat(journal.recoverableReads).isZero();
        assertThat(observed).singleElement().satisfies(retry ->
                assertThat(retry.request().requestFingerprint()).isEqualTo(ORDINARY_SCOPE));
        assertThat(manager.getStateMachine("q-full")).isNull();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void localQuotaStillChecksTheAuthenticatedExplicitOriginalWithoutDispatch() throws Exception {
        var journal = new SessionJournal(Projection.REMOTE);
        var tenants = new InMemoryTenantStore();
        tenants.createTenant(localLimitTenant(TenantStatus.ACTIVE));
        tenants.addUserToTenant("tenant", "alice", TenantRole.MEMBER);
        var manager = atLocalLimit(tenants, journal);
        var request = acceptance("alice", FINGERPRINT);
        var original = manager.submitAuthenticatedQueryAsync("retry", "SELECT 1", session("retry", "alice"),
                request, Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(original.queryId()).isEqualTo("q-remote");
        assertThat(journal.ordinaryReads).isOne();
        assertThat(journal.prepared).containsExactly("retry");
        assertThat(journal.localReads).isZero();
        assertThat(manager.getStateMachine("retry")).isNull();
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("implicit", "SELECT 1",
                session("implicit", "alice"), new QueryAcceptanceRequest("alice", KEY_DIGEST, FINGERPRINT, null, false),
                Optional.empty())).isInstanceOf(TenantQuotaExceededException.class);
        assertThat(journal.ordinaryReads).isOne();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void localQuotaCannotDiscloseAnOriginalToARevokedOrMismatchedTenant() {
        var journal = new SessionJournal(Projection.REMOTE);
        var tenants = new InMemoryTenantStore();
        tenants.createTenant(localLimitTenant(TenantStatus.SUSPENDED));
        tenants.addUserToTenant("tenant", "alice", TenantRole.MEMBER);
        var manager = atLocalLimit(tenants, journal);
        var request = acceptance("alice", FINGERPRINT);
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("suspended", "SELECT 1",
                session("suspended", "alice"), request, Optional.empty()))
                .isInstanceOf(TenantQuotaExceededException.class).hasMessageContaining("SUSPENDED");
        tenants.updateTenant(localLimitTenant(TenantStatus.ACTIVE));
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("moved", "SELECT 1",
                session("moved", "alice").withTenantId("former"), request, Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class);
        var conflicting = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "former"), Instant.EPOCH);
        assertThatThrownBy(() -> manager.submitSessionQueryAsync("claimed", SESSION_SQL,
                session("claimed", conflicting), request, SELECTION, Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class);
        tenants.removeUserFromTenant("tenant", "alice");
        assertThatThrownBy(() -> manager.submitSessionQueryAsync("revoked", SESSION_SQL,
                session("revoked", "alice"), request, SELECTION, Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(journal.prepared).isEmpty();
        assertThat(journal.ordinaryReads).isZero();
        assertThat(journal.authorityReads).isZero();
        assertThat(journal.localReads).isZero();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void localQuotaAllowsOnlyAnExactSessionReceiptBeforeReadingTheCurrentHead() throws Exception {
        var tenants = new InMemoryTenantStore();
        tenants.createTenant(localLimitTenant(TenantStatus.ACTIVE));
        tenants.addUserToTenant("tenant", "alice", TenantRole.MEMBER);
        var request = acceptance("alice", FINGERPRINT);
        var journal = new SessionJournal(Projection.RETAINED);
        var manager = atLocalLimit(tenants, journal);
        var original = manager.submitSessionQueryAsync("selected", SESSION_SQL, session("selected", "alice"),
                request, SELECTION, Optional.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(original.queryId()).isEqualTo("q-remote");
        assertThat(journal.authorityReads).isOne();
        assertThat(journal.localReads).isZero();
        var absent = new SessionJournal(Projection.STALE_LOCAL);
        var full = atLocalLimit(tenants, absent);
        assertThatThrownBy(() -> full.submitSessionQueryAsync("new", SESSION_SQL, session("new", "alice"),
                request, SELECTION, Optional.empty())).isInstanceOf(TenantQuotaExceededException.class);
        assertThat(absent.authorityReads).isOne();
        assertThat(absent.localReads).isZero();
        assertThatThrownBy(() -> full.submitAuthenticatedQueryAsync("new-ordinary", "SELECT 1",
                session("new-ordinary", "alice"), request, Optional.empty()))
                .isInstanceOf(TenantQuotaExceededException.class);
        assertThat(absent.ordinaryReads).isOne();
        assertThat(absent.localReads).isZero();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void durableCapacityAloneDoesNotAuthorizeUnscopedLocalReplay() {
        var tenants = new InMemoryTenantStore();
        tenants.createTenant(localLimitTenant(TenantStatus.ACTIVE));
        tenants.addUserToTenant("tenant", "alice", TenantRole.MEMBER);
        var journal = new SessionJournal(Projection.UNSCOPED);
        var manager = atLocalLimit(tenants, journal);
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("retry", "SELECT 1",
                session("retry", "alice"), acceptance("alice", FINGERPRINT), Optional.empty()))
                .isInstanceOf(TenantQuotaExceededException.class);
        assertThat(journal.ordinaryReads).isZero();
        assertThat(journal.localReads).isZero();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    private static Tenant localLimitTenant(TenantStatus status) {
        return new Tenant("tenant", "Tenant", status, new ResourceQuota(1, 0, 5, 1, 1, 10, 10, 1),
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "owner");
    }

    @Test
    void observationExpiringDuringReceiptReadCannotDiscloseEitherOriginal() {
        var journal = new SessionJournal(Projection.REMOTE);
        var ordinary = expiringMembership(journal);
        var request = acceptance("alice", FINGERPRINT);
        assertThatThrownBy(() -> ordinary.submitAuthenticatedQueryAsync("retry", "SELECT 1",
                session("retry", "alice"), request, Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("expired");
        assertThat(journal.ordinaryReads).isOne();
        var retained = new SessionJournal(Projection.RETAINED);
        var sessionManager = expiringMembership(retained);
        assertThatThrownBy(() -> sessionManager.submitSessionQueryAsync("selected", SESSION_SQL,
                session("selected", "alice"), request, SELECTION, Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("expired");
        assertThat(retained.authorityReads).isOne();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void expiryAfterAcquireReleasesOnlyTheOriginalGrantBeforeAnyJournalWrite() {
        verifyReleaseOnExpiry(false);
    }

    @Test
    void expiryInsideFinalJournalAdmissionReleasesOnlyTheOriginalGrant() {
        verifyReleaseOnExpiry(true);
    }

    private void verifyReleaseOnExpiry(boolean insideJournal) {
        var journal = new SessionJournal(Projection.NONE);
        var issued = new AtomicInteger();
        var released = new AtomicInteger();
        var grant = new ExecutionAnchor("expired", "owner", "process", 1,
                Instant.now(), Instant.now().plusSeconds(30));
        var dispatcher = new QueryManagerAsyncSubmitTest.SlowQueryDispatcher(new CountDownLatch(1), releaseFirst) {
            @Override public Ownership acquireLimitedQueryOwnership(String queryId, String tenant, int limit) {
                assertThat(queryId).isEqualTo(grant.executionId());
                assertThat(tenant).isEqualTo("tenant");
                assertThat(limit).isOne();
                issued.incrementAndGet();
                return new Ownership(true, java.util.OptionalLong.empty(), grant);
            }

            @Override public boolean releaseIssuedQueryOwnership(ExecutionAnchor anchor,
                    Optional<java.util.function.Predicate<ExecutionAnchor>> retire) {
                assertThat(anchor).isSameAs(grant);
                assertThat(retire).isEmpty();
                released.incrementAndGet();
                return true;
            }
        };
        var manager = durableManager(journal, (user, usage) -> VerifiedTenant.durable("tenant", 1, () -> {
            if (issued.get() != 0 && (!insideJournal || journal.ordinaryAdmissions != 0)) {
                throw new AuthorizationDeniedException("Expired after acquire");
            }
        }, () -> {}), dispatcher);
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("expired", "SELECT 1",
                session("expired", "alice"), acceptance("alice", FINGERPRINT), Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("Expired after acquire");
        assertThat(issued).hasValue(1);
        assertThat(released).hasValue(1);
        assertThat(journal.ordinaryAdmissions).isEqualTo(insideJournal ? 1 : 0);
        assertThat(journal.accepted).isNull();
        assertThat(manager.getStateMachine("expired")).isNull();
    }

    @Test
    void expiryDuringCleanupCannotPublishOrNotifyTheOriginalReceipt() {
        var journal = new SessionJournal(Projection.REMOTE);
        var releases = new AtomicInteger();
        var dispatcher = new QueryManagerAsyncSubmitTest.SlowQueryDispatcher(new CountDownLatch(1), releaseFirst) {
            @Override public void releaseQueryOwnership(String queryId) {
                releases.incrementAndGet();
            }
        };
        var manager = durableManager(journal, (user, usage) -> VerifiedTenant.durable("tenant", 0, () -> {
            if (releases.get() != 0) throw new AuthorizationDeniedException("Expired during cleanup");
        }, () -> { throw new TenantQuotaExceededException("tenant full"); }), dispatcher);
        var retries = new AtomicInteger();
        manager.bindOrdinaryRetryObserver(retry -> retries.incrementAndGet());
        assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("retry", "SELECT 1",
                session("retry", "alice"), acceptance("alice", FINGERPRINT), Optional.empty()))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("Expired during cleanup");
        assertThat(journal.ordinaryReads).isOne();
        assertThat(releases).hasValue(1);
        assertThat(retries).hasValue(0);
    }

    private QueryManager expiringMembership(SessionJournal journal) {
        return durableManager(journal, (actor, usage) -> VerifiedTenant.durable("tenant", 0, () -> {
            if (journal.ordinaryReads > 0 || journal.authorityReads > 0) {
                throw new AuthorizationDeniedException("Membership observation expired");
            }
        }, () -> { throw new TenantQuotaExceededException("tenant full"); }));
    }

    private QueryManager atLocalLimit(InMemoryTenantStore tenants, SessionJournal journal) {
        return durableManager(journal, QueryManagerCollaborators.tenant(new TenantResolver(tenants), new QuotaChecker()));
    }

    private QueryManager durableManager(SessionJournal journal,
            org.pangrova.query.lifecycle.TenantAdmissionPort tenant) {
        return durableManager(journal, tenant, secondDispatcher);
    }

    private QueryManager durableManager(SessionJournal journal,
            org.pangrova.query.lifecycle.TenantAdmissionPort tenant, QueryDispatcher dispatcher) {
        var base = QueryManagerTestContexts.minimalAsync(dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, new InMemoryQueryStateJournal());
        var manager = new QueryManager(new QueryManagerContext(base.queryDispatcher(), base.tracingProvider(),
                base.metricsProvider(), tenant, base.admission(), base.audit(), journal, base.eventDispatcher(),
                base.asyncSubmitConfig(), base.asyncExecutor(), base.submitDeadlines(), base.traceContexts(),
                (owner, selection) -> { throw new AssertionError("Unexpected session head read"); }));
        manager.enableDurableTenantCapacity();
        return manager;
    }

    @Test
    void ordinaryQuotaDenialCannotUseALocalProjectionOrAnImplicitKey() {
        var journal = new SessionJournal(Projection.STALE_LOCAL);
        var manager = sessionManager(journal);
        for (boolean explicit : List.of(true, false)) {
            String queryId = "q-denied-" + explicit;
            var request = new QueryAcceptanceRequest("alice", KEY_DIGEST, FINGERPRINT, null, explicit);
            assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync(queryId, "SELECT 1",
                    session(queryId, "alice"), request, Optional.empty()))
                    .isInstanceOf(TenantQuotaExceededException.class);
            assertThat(manager.getStateMachine(queryId)).isNull();
        }
        assertThat(journal.prepared).containsExactly("q-denied-true", "q-denied-false");
        assertThat(journal.ordinaryReads).isOne();
        assertThat(journal.localReads).isZero();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void ordinaryQuotaReplayRejectsAReceiptFromAnotherScopeOrPrincipal() {
        for (var projection : List.of(Projection.UNSCOPED, Projection.FOREIGN)) {
            var journal = new SessionJournal(projection);
            var manager = sessionManager(journal);
            assertThatThrownBy(() -> manager.submitAuthenticatedQueryAsync("q-denied", "SELECT 1",
                    session("q-denied", "alice"), acceptance("alice", FINGERPRINT), Optional.empty()))
                    .isInstanceOf(IdempotencyConflictException.class);
            assertThat(journal.ordinaryReads).isOne();
            assertThat(journal.localReads).isZero();
            assertThat(manager.getStateMachine("q-denied")).isNull();
            assertThat(secondDispatcher.calls).hasValue(0);
        }
    }

    @Test
    void capacityDenialOnlyReplaysTheMatchingPrincipalAndExplicitKey() throws Exception {
        var journal = new InMemoryQueryStateJournal();
        var original = manager(firstDispatcher, journal).submitQueryAsync("q-original", "SELECT 1",
                session("q-original", "alice"), acceptance("alice", FINGERPRINT))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        var full = manager(secondDispatcher, journal, new CountingAdmission(true));

        var replay = full.submitQueryAsync("q-replay", "SELECT 1", session("q-replay", "alice"),
                acceptance("alice", FINGERPRINT)).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(replay).isEqualTo(original);
        assertThat(full.getStateMachine("q-replay")).isNull();
        assertThat(secondDispatcher.calls).hasValue(0);

        assertThatThrownBy(() -> full.submitQueryAsync("q-conflict", "SELECT 2", session("q-conflict", "alice"),
                acceptance("alice", "c".repeat(64)))).isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(() -> full.submitQueryAsync("q-bob", "SELECT 1", session("q-bob", "bob"),
                acceptance("bob", FINGERPRINT))).isInstanceOf(
                        org.pangrova.security.exception.TenantQuotaExceededException.class);
        assertThatThrownBy(() -> full.submitQueryAsync("q-fresh", "SELECT 1", session("q-fresh", "alice"),
                new QueryAcceptanceRequest("alice", KEY_DIGEST, FINGERPRINT, null, false))).isInstanceOf(
                        org.pangrova.security.exception.TenantQuotaExceededException.class);
    }

    @Test
    void sessionQuotaDenialReplaysAcceptanceCommittedRemotelyDuringAdmission() throws Exception {
        var journal = new SessionJournal(Projection.REMOTE);
        var manager = sessionManager(journal);
        var replay = manager.submitSessionQueryAsync("q-candidate", SESSION_SQL, session("q-candidate", "alice"),
                acceptance("alice", FINGERPRINT), SELECTION, Optional.empty())
                .toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertThat(replay.queryId()).isEqualTo("q-remote");
        assertThat(journal.authorityReads).isEqualTo(2);
        assertThat(journal.localReads).isZero();
        assertThat(manager.getStateMachine("q-candidate")).isNull();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void sessionQuotaDenialCannotReplayOnlyALocalProjection() {
        var journal = new SessionJournal(Projection.STALE_LOCAL);
        var manager = sessionManager(journal);
        assertThatThrownBy(() -> manager.submitSessionQueryAsync("q-candidate", SESSION_SQL,
                session("q-candidate", "alice"), acceptance("alice", FINGERPRINT), SELECTION, Optional.empty()))
                .isInstanceOf(TenantQuotaExceededException.class)
                .hasMessageContaining("tenant is full");

        assertThat(journal.authorityReads).isEqualTo(2);
        assertThat(journal.localReads).isZero();
        assertThat(manager.getStateMachine("q-candidate")).isNull();
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void setAcceptanceSendsOriginalOnlyToSessionAdmissionAndRedactsTheJournal() throws Exception {
        var journal = new SessionJournal(Projection.NONE);
        var manager = sessionManager(journal);
        var accepted = manager.submitSessionQueryAsync("q-session", SESSION_SQL, session("q-session", "alice"),
                acceptance("alice", FINGERPRINT), SELECTION, Optional.empty())
                .toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertThat(accepted.queryId()).isEqualTo("q-session");
        assertThat(journal.sessionStatements).containsExactly(SESSION_SQL);
        assertThat(journal.prepared).isEmpty();
        assertThat(journal.stateSql).isEqualTo("SET [redacted]");
        assertThat(journal.accepted.sql()).isEqualTo("SET [redacted]");
        assertThat(journal.accepted.sessionJson()).doesNotContain("sales");
        assertThat(journal.accepted.acceptance().receipt()).isEqualTo(accepted);
    }

    @Test
    void setAcceptanceWithoutSessionKeepsOnlyTheRedactedStatement() throws Exception {
        var journal = new SessionJournal(Projection.NONE);
        var manager = sessionManager(journal);
        var accepted = manager.submitAuthenticatedQueryAsync("q-ordinary", SESSION_SQL,
                session("q-ordinary", "alice"), acceptance("alice", FINGERPRINT), Optional.empty())
                .toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertThat(accepted.queryId()).isEqualTo("q-ordinary");
        assertThat(journal.sessionStatements).isEmpty();
        assertThat(journal.recoverableReads).isZero();
        assertThat(journal.authorityReads).isZero();
        assertThat(journal.stateSql).isEqualTo("SET [redacted]");
        assertThat(journal.accepted.sql()).isEqualTo("SET [redacted]");
        assertThat(journal.accepted.acceptance().receipt()).isEqualTo(accepted);
    }

    private QueryManager sessionManager(SessionJournal journal) {
        var base = QueryManagerTestContexts.minimalAsync(secondDispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, new InMemoryQueryStateJournal(),
                new CountingAdmission(journal.projection != Projection.NONE));
        var tenant = new Tenant("tenant", "Session tenant", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, "fixture");
        return new QueryManager(new QueryManagerContext(base.queryDispatcher(), base.tracingProvider(),
                base.metricsProvider(), (actor, usage) -> VerifiedTenant.resolved(
                        new ResolvedTenantContext(tenant, TenantRole.MEMBER), () -> {}),
                base.admission(), base.audit(), journal, base.eventDispatcher(), base.asyncSubmitConfig(),
                base.asyncExecutor(), base.submitDeadlines(), base.traceContexts(), (owner, selected) ->
                        new SqlSessionState(owner, selected, Map.of("schema", "old"), Instant.now().plusSeconds(60))));
    }

    @Test
    void replayReleasesCandidateAdmissionAndThrottle() throws Exception {
        var journal = new InMemoryQueryStateJournal();
        var first = manager(firstDispatcher, journal);
        var admission = new CountingAdmission();
        var second = manager(secondDispatcher, journal, admission);
        var request = acceptance("alice", FINGERPRINT);
        first.submitQueryAsync("q-original", "SELECT 1", session("q-original", "alice"), request)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(firstDispatcher.started.await(5, TimeUnit.SECONDS)).isTrue();

        second.submitQueryAsync("q-replay", "SELECT 1", session("q-replay", "alice"), request)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(admission.throttleReleases).hasValue(1);
        assertThat(admission.clusterReleases).hasValue(1);
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void sameKeyWithDifferentFingerprintConflicts() {
        var journal = new InMemoryQueryStateJournal();
        var first = manager(firstDispatcher, journal);
        first.submitQueryAsync("q-original", "SELECT 1", session("q-original", "alice"),
                acceptance("alice", FINGERPRINT));

        var admission = new CountingAdmission();
        var second = manager(secondDispatcher, journal, admission);
        assertThatThrownBy(() -> second.submitQueryAsync(
                "q-conflict", "SELECT 2", session("q-conflict", "alice"),
                acceptance("alice", "c".repeat(64))))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThat(admission.throttleReleases).hasValue(1);
        assertThat(admission.clusterReleases).hasValue(1);
        assertThat(secondDispatcher.calls).hasValue(0);
    }

    @Test
    void acceptancePrincipalMustMatchAuthenticatedSession() {
        var journal = new InMemoryQueryStateJournal();
        var manager = manager(firstDispatcher, journal);
        assertThatThrownBy(() -> manager.submitQueryAsync("q-mismatch", "SELECT 1",
                session("q-mismatch", "alice"), acceptance("bob", FINGERPRINT)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("principal");
        assertThat(journal.findAcceptance("bob", KEY_DIGEST)).isEmpty();
        assertThat(firstDispatcher.calls).hasValue(0);
    }

    @Test
    void uncertainCommitReconcilesTheSameQueryAndKeepsExecutionOwnership() throws Exception {
        var journal = new UncertainCommitJournal(new InMemoryQueryStateJournal());
        var manager = manager(firstDispatcher, journal);
        var receipt = manager.submitQueryAsync("q-uncertain", "SELECT 1",
                session("q-uncertain", "alice"), acceptance("alice", FINGERPRINT))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(receipt.queryId()).isEqualTo("q-uncertain");
        assertThat(firstDispatcher.started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(journal.delegate.findAcceptance("alice", KEY_DIGEST)).isPresent();
    }

    private QueryManager manager(CountingDispatcher dispatcher, QueryStateJournal journal) {
        return manager(dispatcher, journal,
                org.pangrova.coordinator.query.QueryManagerCollaborators.admission(null, null));
    }

    private QueryManager manager(CountingDispatcher dispatcher, QueryStateJournal journal,
            org.pangrova.query.lifecycle.QueryAdmissionPort admission) {
        return new QueryManager(QueryManagerTestContexts.minimalAsync(dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, journal, admission));
    }

    private static QueryAcceptanceRequest acceptance(String principal, String fingerprint) {
        return new QueryAcceptanceRequest(principal, KEY_DIGEST, fingerprint);
    }

    private static QuerySession session(String queryId, String principal) {
        return session(queryId, new UserIdentity(principal, Set.of(), Map.of(), Instant.EPOCH));
    }

    private static QuerySession session(String queryId, UserIdentity identity) {
        return new QuerySession(queryId, Map.of(), identity, null,
                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    /** Quota denial must check the selected authority even when a local projection disagrees. */
    private enum Projection { NONE, REMOTE, RETAINED, STALE_LOCAL, UNSCOPED, FOREIGN }

    private record OrdinaryProof(UserIdentity identity) implements ForegroundAuthenticationProof {
        @Override public void bindRequest(ForegroundQueryRequest request) { throw new AssertionError(); }
        @Override public void bindAdmission(ForegroundQueryAdmission admission) { throw new AssertionError(); }
        @Override public void bindSessionRequest(ForegroundSqlSessionRequest request) { throw new AssertionError(); }
    }

    private static final class SessionJournal implements QueryJournalLifecyclePort {
        private final QueryJournalLifecycle local = new QueryJournalLifecycle(new InMemoryQueryStateJournal());
        private final Projection projection;
        private final List<String> sessionStatements = new java.util.ArrayList<>();
        private QueryAcceptanceRequest original;
        private QueryStateEvent accepted;
        private String stateSql;
        private int authorityReads;
        private int localReads;

        private final List<String> prepared = new java.util.ArrayList<>();
        private Optional<ForegroundAuthenticationProof> proof = Optional.empty();
        private int ordinaryReads;
        private int ordinaryAdmissions;
        private int recoverableReads;

        @Override
        public OrdinaryAdmission prepareOrdinary(QuerySession session, QueryAcceptanceRequest request,
                Optional<ForegroundAuthenticationProof> foreground, boolean recoverable) {
            assertThat(session.tenantId()).isEqualTo("tenant");
            assertThat(session.sqlSessionAdmission()).isEmpty();
            assertThat(request.requestFingerprint()).isEqualTo(FINGERPRINT);
            prepared.add(session.queryId());
            proof = foreground;
            var scoped = new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                    ORDINARY_SCOPE, request.ownerEndpoint(), request.explicitKey());
            original = scoped;
            var selected = QueryJournalLifecyclePort.super.prepareOrdinary(session, scoped, foreground, recoverable);
            return new OrdinaryAdmission() {
                @Override public QueryAcceptanceRequest request() { return selected.request(); }

                @Override public Optional<String> verifiedTenantId() {
                    return projection == Projection.UNSCOPED ? Optional.empty() : Optional.of(session.tenantId());
                }

                @Override public Optional<QueryAcceptance> retained() {
                    ordinaryReads++;
                    return switch (projection) {
                        case RETAINED, REMOTE -> receipt("q-remote");
                        case UNSCOPED -> Optional.of(QueryAcceptance.pending(
                                request, "q-unscoped", QueryAcceptance.DEFAULT_RETENTION_MS));
                        case FOREIGN -> Optional.of(QueryAcceptance.pending(
                                acceptance("bob", ORDINARY_SCOPE), "q-foreign", QueryAcceptance.DEFAULT_RETENTION_MS));
                        case STALE_LOCAL, NONE -> Optional.empty();
                    };
                }

                @Override public QueryAcceptanceAdmission accept(QueryStateMachine state, ExecutionAnchor anchor,
                        long retentionMs, Optional<VerifiedTenant> tenant) {
                    assertThat(state.getTenantId()).isEqualTo(session.tenantId());
                    assertThat(state.journalGrant()).isEqualTo(anchor);
                    ordinaryAdmissions++;
                    return selected.accept(state, anchor, retentionMs, tenant);
                }
            };
        }

        @Override
        public QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
                QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
            recoverableReads++;
            return QueryJournalLifecyclePort.super.acceptRecoverableRead(queryId, sql, session, state, request,
                    retentionMs, anchor);
        }

        private SessionJournal(Projection projection) {
            this.projection = projection;
        }

        @Override
        public Optional<QueryAcceptance> findSessionAcceptance(SqlSessionAdmission.Request selected,
                QuerySession session, QueryAcceptanceRequest request, String sql) {
            assertThat(selected.selection()).isEqualTo(SELECTION);
            assertThat(selected.scopedRequestFingerprint()).isEqualTo(request.requestFingerprint());
            authorityReads++;
            assertThat(sql).isEqualTo(SESSION_SQL);
            assertThat(session.tenantId()).isEqualTo("tenant");
            assertThat(request.principal()).isEqualTo("alice");
            assertThat(request.idempotencyKeyDigest()).isEqualTo(KEY_DIGEST);
            if (authorityReads == 1) {
                assertThat(session.sqlSessionAdmission()).isEmpty();
                original = request;
                return projection == Projection.RETAINED ? receipt("q-remote") : Optional.empty();
            }
            var admission = session.sqlSessionAdmission().orElseThrow();
            assertThat(admission.state().selection()).isEqualTo(SELECTION);
            assertThat(admission.scopedRequestFingerprint()).isEqualTo(original.requestFingerprint());
            assertThat(request).isEqualTo(original);
            return projection == Projection.REMOTE ? receipt("q-remote") : Optional.empty();
        }

        @Override
        public Optional<QueryAcceptance> findAcceptance(String principal, String key) {
            localReads++;
            assertThat(principal).isEqualTo(original.principal());
            assertThat(key).isEqualTo(original.idempotencyKeyDigest());
            return projection == Projection.STALE_LOCAL ? receipt("q-stale-local") : Optional.empty();
        }

        private Optional<QueryAcceptance> receipt(String queryId) {
            return Optional.of(QueryAcceptance.pending(original, queryId, QueryAcceptance.DEFAULT_RETENTION_MS));
        }

        @Override public QueryAcceptanceAdmission acceptSession(String queryId, String originalSql,
                QuerySession session, QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
                ExecutionAnchor anchor, VerifiedTenant tenant) {
            assertThat(session.sqlSessionAdmission().orElseThrow().state().selection()).isEqualTo(SELECTION);
            assertThat(request).isEqualTo(original);
            sessionStatements.add(originalSql);
            return QueryJournalLifecyclePort.super.acceptSession(
                    queryId, originalSql, session, state, request, retentionMs, anchor, tenant);
        }

        @Override public QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
                QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
            if (projection != Projection.NONE) {
                throw new AssertionError("A rejected candidate cannot create an acceptance");
            }
            stateSql = state.getSql();
            var result = local.accept(queryId, sql, session, state, request, retentionMs, anchor);
            if (result.newExecution()) accepted = local.latestQueryEvent(queryId).orElseThrow();
            return result;
        }

        @Override public void queued(String queryId, String sql, QuerySession session, QueryStateMachine state,
                ExecutionAnchor anchor) {
            throw new AssertionError("A rejected candidate cannot be queued");
        }

        @Override public boolean reserveCoordinatorStatement(QueryStateMachine state) {
            return local.reserveCoordinatorStatement(state);
        }
        @Override public void purgeExpiredAcceptances() { local.purgeExpiredAcceptances(); }
        @Override public void terminal(QueryTerminalCleanup.Context context) { local.terminal(context); }
        @Override public Optional<QueryState> lookup(String id) { return local.lookup(id); }
        @Override public Optional<QueryState> lookupForPrincipal(String id, String principal, String tenantClaim) {
            return local.lookupForPrincipal(id, principal, tenantClaim);
        }
        @Override public void setOwner(String owner) { local.setOwner(owner); }
        @Override public Optional<Predicate<ExecutionAnchor>> durableRetirement() { return local.durableRetirement(); }
        @Override public void purgeLocal(String id, QueryStateMachine state) { local.purgeLocal(id, state); }
        @Override public boolean hasLatestEvent(String id) { return local.hasLatestEvent(id); }
        @Override public void appendQueryEvent(QueryStateEvent event) { local.appendQueryEvent(event); }
        @Override public void appendQueryEventSync(QueryStateEvent event) { local.appendQueryEventSync(event); }
        @Override public void appendTaskEvent(TaskStateEvent event) { local.appendTaskEvent(event); }
        @Override public void appendTaskEventSync(TaskStateEvent event) { local.appendTaskEventSync(event); }
        @Override public void purgeQuery(String id) { local.purgeQuery(id); }
        @Override public void close() { local.close(); }
        @Override public boolean isDrained() { return local.isDrained(); }
        @Override public Optional<QueryStateEvent> latestQueryEvent(String id) { return local.latestQueryEvent(id); }
        @Override public Optional<String> latestQueryStateForPrincipal(String id, String principal) {
            return local.latestQueryStateForPrincipal(id, principal);
        }
    }

    private static final class CountingAdmission implements org.pangrova.query.lifecycle.QueryAdmissionPort {
        private final AtomicInteger throttleReleases = new AtomicInteger();
        private final AtomicInteger clusterReleases = new AtomicInteger();
        private final boolean full;

        private CountingAdmission() { this(false); }

        private CountingAdmission(boolean full) { this.full = full; }

        @Override
        public boolean acquireHealthProbe() {
            return true;
        }

        @Override
        public void recordOutcome(org.pangrova.query.api.enums.QueryState state,
                org.pangrova.query.api.error.QueryFailure failure) {
        }

        @Override
        public void checkCluster(String queryId, org.pangrova.security.api.tenant.ResolvedTenantContext tenant,
                QueryStateMachine state) {
            if (full) throw new org.pangrova.security.exception.TenantQuotaExceededException("tenant is full");
            state.retainAdmissionRelease(clusterReleases::incrementAndGet);
        }

        @Override
        public void checkThrottle(String queryId, QuerySession session) {
        }

        @Override
        public void releaseThrottle(String queryId) {
            throttleReleases.incrementAndGet();
        }

        @Override
        public void setClusterController(
                org.pangrova.scheduler.api.admission.ClusterAdmissionController controller) {
        }
    }

    private static final class CountingDispatcher extends QueryManagerAsyncSubmitTest.SlowQueryDispatcher {
        private final AtomicInteger calls = new AtomicInteger();
        private final CountDownLatch started;

        private CountingDispatcher(CountDownLatch release) {
            super(new CountDownLatch(1), release);
            this.started = new CountDownLatch(1);
        }

        @Override
        public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                QuerySession session) {
            calls.incrementAndGet();
            started.countDown();
            return super.executeAsync(state, sql, session);
        }
    }

    private static final class UncertainCommitJournal implements QueryStateJournal {
        private final InMemoryQueryStateJournal delegate;

        private UncertainCommitJournal(InMemoryQueryStateJournal delegate) {
            this.delegate = delegate;
        }

        @Override
        public void appendQueryEvent(QueryStateEvent event) {
            delegate.appendQueryEvent(event);
        }

        @Override
        public void appendQueryEventSync(QueryStateEvent event) {
            delegate.appendQueryEventSync(event);
        }

        @Override
        public QueryAcceptanceAdmission acceptQuerySync(QueryStateEvent event) {
            delegate.acceptQuerySync(event);
            throw new JournalWriteException("Commit response lost", new IllegalStateException("lost response"),
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }

        @Override
        public void appendOwnedTerminalSync(QueryStateEvent event,
                org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
            delegate.appendOwnedTerminalSync(event, anchor);
        }

        @Override
        public void appendFencedAdmissionSync(QueryStateEvent event,
                org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
            delegate.appendFencedAdmissionSync(event, anchor);
        }

        @Override
        public QueryAcceptanceAdmission acceptFencedQuerySync(QueryStateEvent event,
                org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
            return delegate.acceptFencedQuerySync(event, anchor);
        }

        @Override
        public Optional<org.pangrova.query.api.journal.QueryAcceptance> findAcceptance(String principal,
                String idempotencyKeyDigest) {
            return delegate.findAcceptance(principal, idempotencyKeyDigest);
        }

        @Override
        public void appendTaskEvent(TaskStateEvent event) {
            delegate.appendTaskEvent(event);
        }

        @Override
        public void appendTaskIssuancesSync(List<TaskStateEvent> events) {
            delegate.appendTaskIssuancesSync(events);
        }

        @Override
        public void appendTaskEventSync(TaskStateEvent event) {
            delegate.appendTaskEventSync(event);
        }

        @Override
        public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
            return delegate.latestQueryEvent(queryId);
        }

        @Override
        public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
            return delegate.latestQueryStateForPrincipal(queryId, principal);
        }

        @Override
        public void purgeQuery(String queryId) {
            delegate.purgeQuery(queryId);
        }

        @Override
        public void purgeExpiredAcceptances() {
            delegate.purgeExpiredAcceptances();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public boolean isDrained() {
            return delegate.isDrained();
        }
    }
}
