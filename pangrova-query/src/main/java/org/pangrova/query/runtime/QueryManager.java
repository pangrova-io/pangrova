package org.pangrova.query.runtime;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import java.util.function.Function;
import java.util.function.Predicate;
import org.pangrova.query.retention.QueryRetentionScheduler;

import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;
import org.pangrova.query.lifecycle.TenantAdmissionPort;

import org.pangrova.query.lifecycle.QueryStateMachine;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.query.api.enums.QueryState;

import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import java.util.Set;
import org.pangrova.query.lifecycle.QueryRegistry;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongSupplier;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.pangrova.query.api.retention.ReaderPinLifecycle;
import org.pangrova.query.retention.ReaderPinRenewal;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.query.api.lifecycle.QueryOperation;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.query.api.lifecycle.AcceptedQueryControl;
import org.pangrova.query.api.lifecycle.QueryTimeoutHandler;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.tracing.Span;
import org.pangrova.observability.api.tracing.enums.SpanKind;
import org.pangrova.observability.api.tracing.Scope;
import org.pangrova.observability.api.tracing.TracingProvider;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.observability.logging.LogContext;
import org.pangrova.query.runtime.enums.AdmissionRejection;

@ThreadSafe
public final class QueryManager implements AcceptedQueryControl, QueryTimeoutHandler {

    private static final Logger LOG = LoggerFactory.getLogger(QueryManager.class);
    private static final String DRAIN_REJECTION_MESSAGE =
            "Coordinator is draining, not accepting new queries";

    private final QueryRegistry queries;
    private final Map<String, QueryStateMachine> pendingCandidateCleanup = new ConcurrentHashMap<>();
    private final Map<String, QueryStateMachine> pendingRecoveryCleanup = new ConcurrentHashMap<>();
    private final Set<QueryStateMachine> candidateCleanupClaims = ConcurrentHashMap.newKeySet();
    private final Set<String> pendingCancellations = ConcurrentHashMap.newKeySet();
    private final QueryTerminalCleanup terminalCleanup;
    private final org.pangrova.query.lifecycle.QueryAdmissionPort admission;
    private final ReentrantReadWriteLock queryLifecycleLock = new ReentrantReadWriteLock();
    private final QueryExecutionPort queryDispatcher;
    private final TracingProvider tracingProvider;
    private final ExecutionTraceContextFactory traceContexts;
    private final TenantAdmissionPort tenantAdmission;
    private final SqlSessionQueryAdmission sqlSessionAdmission;
    private final Function<String, TenantAdmissionPort.LocalUsage> tenantUsage;
    private final QueryRetentionScheduler cleanupScheduler;
    private final org.pangrova.query.lifecycle.QueryAuditPort auditBridge;
    private final LongCounter querySubmitCounter;
    private final QueryTerminalEvents terminalEvents;
    private final QueryLifecycleMetrics lifecycleMetrics;
    private volatile boolean draining;
    private final org.pangrova.query.lifecycle.QueryJournalLifecyclePort journalLifecycle;
    private final Optional<Predicate<ExecutionAnchor>> durableRetirement;
    private final QueryAsyncSubmission asyncSubmission;
    private volatile java.util.function.Consumer<ExecutionAnchor> shuffleCleanupPending = ignored -> { };
    private volatile boolean durableTenantCapacity;
    private final Optional<ReaderPinLifecycle> readerPinLifecycle;
    private final Optional<ReaderPinRenewal> readerPinRenewal;

    public QueryManager(QueryManagerContext deps) {
        this(deps, Optional.empty(), System::nanoTime);
    }

    public QueryManager(QueryManagerContext deps, Optional<ReaderPinLifecycle> readerPins) {
        this(deps, readerPins, System::nanoTime);
    }

    /** Creates a manager with an injected monotonic clock and no reader-pin owner. */
    public QueryManager(QueryManagerContext deps, LongSupplier nanoClock) {
        this(deps, Optional.empty(), nanoClock);
    }

    /** Creates a manager with the exact reader-pin owner and monotonic clock. */
    public QueryManager(QueryManagerContext deps, Optional<ReaderPinLifecycle> readerPins, LongSupplier nanoClock) {
        java.util.Objects.requireNonNull(nanoClock, "nanoClock");
        this.readerPinLifecycle = java.util.Objects.requireNonNull(readerPins, "readerPins");
        this.readerPinRenewal = readerPins.map(lifecycle ->
                new ReaderPinRenewal(lifecycle, this::getActiveQueryIds, nanoClock));
        this.queryDispatcher = java.util.Objects.requireNonNull(deps.queryDispatcher(), "queryDispatcher");
        this.tracingProvider = deps.tracingProvider();
        this.traceContexts = deps.traceContexts();
        this.tenantAdmission = deps.tenantAdmission();
        this.queries = new QueryRegistry(tenantAdmission != null);
        this.tenantUsage = queries::tenantUsage;
        this.lifecycleMetrics = new QueryLifecycleMetrics(deps.metricsProvider(), nanoClock);
        this.terminalCleanup = new QueryTerminalCleanup(queryDispatcher, this::appendTerminalJournal,
                this::emitTerminalEvents,
                this::releasePhysicalQuery, nanoClock, lifecycleMetrics::recordLocalRelease);
        this.queryDispatcher.addQueryDrainProgressListener(terminalCleanup::onDrainProgress);
        this.auditBridge = java.util.Objects.requireNonNull(deps.audit(), "audit");
        this.admission = java.util.Objects.requireNonNull(deps.admission(), "admission");
        this.journalLifecycle = deps.journal();
        this.sqlSessionAdmission = new SqlSessionQueryAdmission(deps.sqlSessions(), journalLifecycle);
        this.durableRetirement = journalLifecycle.durableRetirement();
        this.cleanupScheduler = new QueryRetentionScheduler(queries,
                terminalCleanup::isPending, this::retryPendingTerminalCompletions,
                journalLifecycle::purgeExpiredAcceptances);
        var asyncConfig = deps.asyncSubmitConfig();
        this.asyncSubmission = asyncConfig != null && asyncConfig.enabled() && deps.asyncExecutor() != null
                ? new QueryAsyncSubmission(queryDispatcher, asyncConfig, deps.asyncExecutor(), deps.submitDeadlines(),
                        lifecycleMetrics, this::failQuery, this::applyDispatchResult)
                : null;
        this.querySubmitCounter = createCounter(deps.metricsProvider(),
                "pangrova.coordinator.queries.submitted", "Total queries submitted", "queries");
        this.terminalEvents = new QueryTerminalEvents(auditBridge, admission,
                createCounter(deps.metricsProvider(), "pangrova.coordinator.queries.completed",
                        "Total queries completed", "queries"),
                createCounter(deps.metricsProvider(), "pangrova.coordinator.queries.failed",
                        "Total queries failed", "queries"),
                lifecycleMetrics);
    }

    private static LongCounter createCounter(MetricsProvider provider,
                                              String name, String description, String unit) {
        if (provider == null) {
            return null;
        }
        return provider.createCounter(name, description, unit);
    }

    public void setShuffleCleanupPending(
            java.util.function.Consumer<ExecutionAnchor> recorder) {
        shuffleCleanupPending = java.util.Objects.requireNonNull(recorder, "recorder");
        queries.forEach((queryId, state) -> installShuffleTerminalSeal(state));
    }

    private void installShuffleTerminalSeal(QueryStateMachine state) {
        state.setBeforeTerminalTransition(() -> {
            var grant = state.journalGrant();
            if (grant != null && state.hasJournalOwnership()) shuffleCleanupPending.accept(grant);
        });
    }

    private void incrementCounter(LongCounter counter) { if (counter != null) counter.add(1); }

    /** Synchronous caller of the same submission receipt used by HTTP. */
    public QuerySubmissionResult submitQuery(String queryId, String sql, QuerySession session) {
        return submitQuery(queryId, sql, session, null);
    }

    /** Synchronously returns the durable acceptance receipt when idempotency material is supplied. */
    @Override
    public QuerySubmissionResult submitQuery(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest acceptance) {
        return awaitSubmission(startSubmission(queryId, sql, session, acceptance, null));
    }

    /** Internal scheduled quality only; ordinary SQL never supplies a maintenance term. */
    @org.pangrova.common.api.annotation.Internal
    public QuerySubmissionResult submitScheduledQualityQuery(String queryId, String sql, QuerySession session,
            QueryJournalLifecyclePort.ScheduledQualityRead read) {
        return awaitSubmission(startSubmission(queryId, sql, session, null, null, null, false,
                java.util.Objects.requireNonNull(read, "read"), null, Optional.empty()));
    }

    /** Internal refresh of one durable materialization occurrence, never an ordinary SQL session. */
    @org.pangrova.common.api.annotation.Internal
    public QuerySubmissionResult submitScheduledMaterializationQuery(String queryId, String sql, QuerySession session,
            QueryJournalLifecyclePort.ScheduledMaterializationRefresh refresh) {
        if (!queryId.equals(java.util.Objects.requireNonNull(refresh, "refresh").queryId())) {
            throw new SecurityException("Scheduled materialization changed occurrence identity");
        }
        return awaitSubmission(startSubmission(queryId, sql, session, null, null, null, false,
                refresh, null, Optional.empty()));
    }

    /** Only the server's quality runner can submit its generated read under a suspended parent. */
    @org.pangrova.common.api.annotation.Internal
    public QuerySubmissionResult submitQualityRead(String queryId, String sql, QuerySession session,
            ExecutionAnchor parentGrant, Optional<QueryJournalLifecyclePort.ManualQualityRead> manual) {
        var borrowed = new BorrowedRead(parentGrant, manual);
        manual.ifPresent(read -> read.requireOriginal(queryId, sql, session));
        return awaitSubmission(startSubmission(queryId, sql, session, null, null, null, false,
                null, borrowed, Optional.empty()));
    }

    private record BorrowedRead(ExecutionAnchor grant, Optional<QueryJournalLifecyclePort.ManualQualityRead> manual) {
        private BorrowedRead {
            java.util.Objects.requireNonNull(grant, "grant");
            if (manual.isPresent() && !grant.equals(manual.orElseThrow().parent())) {
                throw new IllegalArgumentException("Manual quality read changed its original parent");
            }
        }
    }

    private static QuerySubmissionResult awaitSubmission(QueryAsyncSubmission.Pending pending) {
        try {
            return pending.receipt().get();
        } catch (InterruptedException interrupted) {
            try {
                pending.interrupt().run();
            } finally {
                Thread.currentThread().interrupt();
            }
            throw new QueryRejectedException("Query submission was interrupted");
        } catch (ExecutionException failed) {
            var cause = failed.getCause();
            if (cause instanceof RuntimeException runtime) throw runtime;
            if (cause instanceof Error error) throw error;
            throw new CompletionException(cause);
        }
    }

    /** Admits the query and returns its receipt once the execution owner publishes readiness. */
    public CompletionStage<QuerySubmissionResult> submitQueryAsync(String queryId, String sql, QuerySession session) {
        return submitQueryAsync(queryId, sql, session, null);
    }

    /** Returns the durable acceptance receipt while execution continues under the same owner. */
    public CompletionStage<QuerySubmissionResult> submitQueryAsync(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest acceptance) {
        return startSubmission(queryId, sql, session, acceptance, null).receipt().minimalCompletionStage();
    }

    /** Production HTTP submit may offer an authenticated original retry, never a SQL session or a server child. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAuthenticatedQueryAsync(String queryId, String sql,
            QuerySession session, QueryAcceptanceRequest acceptance,
            Optional<ForegroundAuthenticationProof> foregroundProof) {
        checkNotNull(acceptance, "Authenticated query requires durable query acceptance");
        checkNotNull(foregroundProof, "foregroundProof must not be null");
        return startSubmission(queryId, sql, session, acceptance, null, null, true, null, null, foregroundProof)
                .receipt().minimalCompletionStage();
    }

    /** Carries a fresh authenticated retry after its temporary candidate and tenant admission are released. */
    @org.pangrova.common.api.annotation.Internal
    public record OrdinaryQueryRetry(QueryAcceptance original, QueryAcceptanceRequest request, String sql,
            QuerySession session) {}

    private final OrdinaryRetryObservation ordinaryRetry = new OrdinaryRetryObservation();

    /** Installs one service-owned recovery observer; the observer has no implicit task authority. */
    @org.pangrova.common.api.annotation.Internal
    public void bindOrdinaryRetryObserver(java.util.function.Consumer<OrdinaryQueryRetry> observer) {
        ordinaryRetry.install(observer);
    }

    /** Internal, explicitly assembled client SQL session submission. Stateless public requests use the old entry. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitSessionQueryAsync(String queryId, String sql,
            QuerySession session, QueryAcceptanceRequest acceptance, SqlSessionState.Selection selection,
            Optional<ForegroundAuthenticationProof> foregroundProof) {
        if (!sqlSessionAdmission.enabled() || tenantAdmission == null) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        checkNotNull(acceptance, "SQL session requires durable query acceptance");
        checkNotNull(selection, "SQL session requires an explicit revision");
        return startSubmission(queryId, sql, session, acceptance, null, selection, false, null, null,
                foregroundProof)
                .receipt().minimalCompletionStage();
    }

    /** Accept the original authenticated Dataset Flight request without treating its callback or diagnostic label as SQL. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAuthenticatedDatasetFlight(String queryId,QuerySession session,
            QueryAcceptanceRequest acceptance,ForegroundAuthenticationProof foreground,QueryExecutionPort.AdmittedRead callback){
        java.util.Objects.requireNonNull(callback);java.util.Objects.requireNonNull(foreground);
        if(acceptance==null || acceptance.explicitKey() || acceptance.ownerEndpoint()==null
                || !queryId.equals(session.queryId()) || !session.userIdentity().principal().equals(acceptance.principal()))
            throw new IllegalArgumentException("Dataset Flight requires the original foreground actor and owner route");
        return startSubmission(queryId,"DATASET RETAINED BLOB FLIGHT",session,acceptance,callback,null,true,null,null,
                Optional.of(foreground)).receipt().minimalCompletionStage();
    }

    /** Server-owned Dataset actions. Only MERGE can also be submitted with a replay key. */
    public enum RetainedHistoryAction {
        ENROLL("DATASET RETAINED HISTORY ENROLL", true),
        MERGE("REALTIME MERGE RETAINED BASE", true),
        STAGE("DATASET RETAINED HISTORY STAGE", false),
        SUCCESSOR("DATASET RETAINED HISTORY SUCCESSOR", false);

        private final String label;
        private final boolean write;

        RetainedHistoryAction(String label, boolean write) {
            this.label = label;
            this.write = write;
        }

        public String label() {
            return label;
        }
    }

    /** The signed actor, owner route and immutable selector enter the original ordinary journal together. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAuthenticatedHistory(RetainedHistoryAction action,
            QuerySession session, QueryAcceptanceRequest acceptance, ForegroundAuthenticationProof proof,
            QueryExecutionPort.AdmittedOperation operation) {
        if (action == null || proof == null || acceptance == null || acceptance.ownerEndpoint() == null
                || acceptance.ownerEndpoint().routeTicket() == null || acceptance.ownerEndpoint().routeTicket().isBlank()
                || session.tenantId() == null || session.tenantId().isBlank() || session.userIdentity() == null
                || !session.userIdentity().equals(proof.identity()) || operation instanceof InternalQueryWrite
                || action.write != (operation instanceof QueryExecutionPort.AdmittedWrite)
                || action.write == (operation instanceof QueryExecutionPort.AdmittedRead)
                || acceptance.explicitKey() && action != RetainedHistoryAction.MERGE) {
            throw new IllegalArgumentException("History requires its original foreground actor, action and owner route");
        }
        if (acceptance.explicitKey() && asyncSubmission == null) {
            throw new IllegalStateException("Asynchronous query admission is unavailable");
        }
        return startSubmission(session.queryId(), action.label, session, acceptance, operation, null, true, null, null,
                Optional.of(proof)).receipt().minimalCompletionStage();
    }

    /** Journal the original Dataset version/manifest before compiling its retained read. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAuthenticatedDatasetSnapshot(String queryId, QuerySession session,
            QueryAcceptanceRequest acceptance, ForegroundAuthenticationProof proof, QueryExecutionPort.AdmittedRead operation) {
        java.util.Objects.requireNonNull(proof, "proof");
        java.util.Objects.requireNonNull(operation, "operation");
        if (acceptance == null || acceptance.explicitKey() || acceptance.ownerEndpoint() == null
                || !queryId.equals(session.queryId()) || !session.userIdentity().principal().equals(acceptance.principal())) {
            throw new IllegalArgumentException("Snapshot requires its authenticated foreground actor and owner route");
        }
        return startSubmission(queryId, "DATASET SNAPSHOT READ", session, acceptance, operation, null, true, null, null,
                Optional.of(proof)).receipt().minimalCompletionStage();
    }

    /** Submits a server-authored read through normal tenant, query and durable execution admission.
     * The diagnostic label is audit metadata, not executable SQL or a client-supplied command.
     */
    public CompletionStage<QuerySubmissionResult> submitAdmittedRead(String queryId, String diagnosticLabel,
            QuerySession session, QueryExecutionPort.AdmittedRead read) {
        java.util.Objects.requireNonNull(read, "read");
        return startSubmission(queryId, diagnosticLabel, session, null, read).receipt().minimalCompletionStage();
    }

    /**
     * Private readback borrows the original durable parent's admitted capacity, not a new tenant slot.
     * The callback remains server-authored and uses the ordinary execution and drain owner.
     */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAdmittedQualityRead(String queryId, String diagnosticLabel,
            QuerySession session, ExecutionAnchor parentGrant, QueryExecutionPort.AdmittedRead read) {
        java.util.Objects.requireNonNull(parentGrant, "parentGrant");
        java.util.Objects.requireNonNull(read, "read");
        if (queryId.equals(parentGrant.executionId())) {
            throw new IllegalArgumentException("Original readback requires a distinct child execution");
        }
        return startSubmission(queryId, diagnosticLabel, session, null, new OriginalWitnessChildRead(read),
                null, false, null, new BorrowedRead(parentGrant, Optional.empty()), Optional.empty())
                .receipt().minimalCompletionStage();
    }

    private record OriginalWitnessChildRead(QueryExecutionPort.AdmittedRead read)
            implements QueryExecutionPort.AdmittedRead {
        @Override
        public CompletionStage<QueryDispatchOutcome> dispatch(QueryStateMachine state, QuerySession session) {
            return read.dispatch(state, session);
        }
    }

    /** Retained FILE writes carry the authenticated foreground request through the same durable write admission. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAuthenticatedFileInsert(String sql, QuerySession session,
            QueryAcceptanceRequest request, ForegroundAuthenticationProof proof,
            QuerySession.RetainedFileAuthority file, QueryExecutionPort.AdmittedWrite write) {
        if (proof == null || request == null || request.explicitKey() || request.ownerEndpoint() == null
                || session.userIdentity() == null || !proof.identity().equals(session.userIdentity())
                || !request.principal().equals(session.userIdentity().principal()) || session.tenantId() == null
                || session.tenantId().isBlank() || write == null || write instanceof InternalQueryWrite) {
            throw new IllegalArgumentException("Retained FILE requires its foreground actor and implicit query grant");
        }
        var operation = new RetainedFileWrite(java.util.Objects.requireNonNull(file), write);
        return startSubmission(session.queryId(), sql, session, request, operation, null, true, null, null,
                Optional.of(proof)).receipt().minimalCompletionStage();
    }

    private record RetainedFileWrite(QuerySession.RetainedFileAuthority authority,
            QueryExecutionPort.AdmittedWrite write) implements QueryExecutionPort.AdmittedWrite {
        @Override
        public CompletionStage<QueryDispatchOutcome> dispatch(QueryStateMachine state, QuerySession session) {
            if (session.retainedFileAuthority().orElseThrow() != authority) {
                throw new SecurityException("Retained FILE dispatch changed its accepted request");
            }
            return write.dispatch(state, session);
        }
    }

    /** Internal server-authored write through ordinary tenant, journal and query ownership admission. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAdmittedWrite(String queryId, String diagnosticLabel,
            QuerySession session, QueryExecutionPort.AdmittedWrite write) {
        java.util.Objects.requireNonNull(write, "write");
        return startSubmission(queryId, diagnosticLabel, session, null, write).receipt().minimalCompletionStage();
    }

    /**
     * Accept one authenticated server-authored write on the existing bounded dispatch queue.
     * Only the acceptance is replayable. The closure belongs to this live query owner alone.
     */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QuerySubmissionResult> submitAcceptedWrite(String queryId, String diagnosticLabel,
            QuerySession session, QueryAcceptanceRequest acceptance, QueryExecutionPort.AdmittedWrite write) {
        java.util.Objects.requireNonNull(write, "write");
        if (asyncSubmission == null) throw new IllegalStateException("Asynchronous query admission is unavailable");
        if (write instanceof InternalQueryWrite || acceptance == null || !acceptance.explicitKey()
                || acceptance.ownerEndpoint() == null || acceptance.ownerEndpoint().routeTicket() == null
                || acceptance.ownerEndpoint().routeTicket().isBlank() || session.tenantId() == null
                || session.tenantId().isBlank() || !queryId.equals(session.queryId())) {
            throw new IllegalArgumentException("Accepted write requires an explicit key, owner route and tenant");
        }
        return startSubmission(queryId, diagnosticLabel, session, acceptance, write).receipt().minimalCompletionStage();
    }

    // Dataset endpoints need a live result after durable acceptance. The receipt alone carries
    // neither the stream endpoint nor the value captured by the metadata callback.
    private static boolean requiresCallbackResult(boolean foreground, QueryAcceptanceRequest acceptance,
            QueryExecutionPort.AdmittedOperation callback) {
        return foreground && callback != null && acceptance != null && !acceptance.explicitKey();
    }

    private QueryAsyncSubmission.Pending startSubmission(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest acceptance, QueryExecutionPort.AdmittedOperation admittedOperation) {
        return startSubmission(queryId, sql, session, acceptance, admittedOperation, null,
                false, null, null, Optional.empty());
    }

    private QueryAsyncSubmission.Pending startSubmission(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest acceptance, QueryExecutionPort.AdmittedOperation admittedOperation,
            SqlSessionState.Selection sqlSession, boolean authenticatedOrdinary,
            QueryJournalLifecyclePort.InternalScheduledQuery scheduled,
            BorrowedRead borrowed, Optional<ForegroundAuthenticationProof> foregroundProof) {
        checkNotNull(queryId, "queryId must not be null");
        checkNotNull(sql, "sql must not be null");
        checkNotNull(session, "session must not be null");
        if (session.sqlSessionAdmission().isPresent() || session.maintenanceStatementAuthority().isPresent()
                || session.retainedFileAuthority().isPresent()) {
            throw new IllegalArgumentException("Submitted query cannot supply an already admitted SQL session");
        }
        if (acceptance != null && (session.userIdentity() == null
                || !acceptance.principal().equals(session.userIdentity().principal()))) {
            throw new IllegalArgumentException("Acceptance principal does not match the query session");
        }
        QuerySession submittedSession = session.withQueryId(queryId);
        QueryStateMachine stateMachine = reserveCandidate(queryId, sql, submittedSession);
        if (stateMachine == null) {
            lifecycleMetrics.recordRejection(AdmissionRejection.ADMISSION_CLOSED);
            throw new QueryRejectedException(DRAIN_REJECTION_MESSAGE);
        }
        Span span = null;
        StartedSubmission started;
        try (Scope parent = submittedSession.traceContext().makeCurrent()) {
            span = tracingProvider.startSpan("query.submit", SpanKind.SERVER);
            span.setAttribute("query.id", queryId);
            Map<String, String> previousLogContext = LogContext.snapshot();
            try (Scope current = span.makeCurrent()) {
                submittedSession = submittedSession.withTraceContext(traceContexts.capture());
                LogContext.set(submittedSession.traceContext().traceId(), submittedSession.traceContext().spanId());
                LogContext.setQueryId(queryId);
                if (sqlSession == null) {
                    auditBridge.prepareSubmittedLineage(queryId, stateMachine.getSql(), submittedSession, stateMachine);
                }
                started = executeQuery(queryId, sql, submittedSession, stateMachine, acceptance,
                        admittedOperation, sqlSession, authenticatedOrdinary, scheduled, borrowed,
                        foregroundProof);
            } finally {
                LogContext.restore(previousLogContext);
            }
        } catch (RuntimeException | Error failure) {
            recordSubmissionFailure(queryId, stateMachine, failure);
            pendingCancellations.remove(queryId);
            boolean ownsRegistration = queries.get(queryId) == stateMachine;
            if (ownsRegistration) {
                queries.releaseSubmission(queryId, stateMachine);
            } else {
                Throwable cleanupFailure = cleanupRejectedCandidate(queryId, stateMachine, failure);
                if (cleanupFailure != null) {
                    LOG.error("event=query_candidate_cleanup_pending queryId={}", queryId, cleanupFailure);
                }
            }
            boolean accepted = acceptance != null && stateMachine.hasJournalOwnership()
                    && ownsRegistration;
            ResourceCloser.closeAll(failure,
                    () -> {
                        if (ownsRegistration) {
                            finishSubmission(null, queryId, stateMachine, failure);
                        }
                    },
                    ResourceCloser.present(span, Span::end));
            if (accepted && !requiresCallbackResult(authenticatedOrdinary, acceptance, admittedOperation)) {
                return QueryAsyncSubmission.Pending.completed(
                        QueryAcceptance.pending(acceptance, queryId,
                                QueryAcceptance.DEFAULT_RETENTION_MS).receipt());
            }
            throw failure;
        }

        if (started.pending() == null) {
            span.end();
            return QueryAsyncSubmission.Pending.completed(started.acceptanceReceipt());
        }
        var pending = started.pending();
        var receiptSession = submittedSession;
        var readinessSpan = span;
        var receipt = pending.receipt().whenComplete((result, failure) -> {
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                    ? failure.getCause() : failure;
            var previousLogContext = LogContext.snapshot();
            try (Scope scope = receiptSession.traceContext().makeCurrent()) {
                LogContext.set(receiptSession.traceContext().traceId(), receiptSession.traceContext().spanId());
                LogContext.setQueryId(queryId);
                if (cause != null) recordSubmissionFailure(queryId, stateMachine, cause);
            } finally {
                ResourceCloser.closeAll(cause,
                        () -> finishSubmission(started.operation(), queryId, stateMachine, cause),
                        readinessSpan::end,
                        () -> LogContext.restore(previousLogContext));
            }
        });
        return new QueryAsyncSubmission.Pending(receipt, pending.interrupt());
    }

    private QueryStateMachine reserveCandidate(String queryId, String sql, QuerySession session) {
        queryLifecycleLock.readLock().lock();
        try {
            if (draining) return null;
            if (queries.get(queryId) != null) {
                throw new QueryRejectedException("Query already registered: queryId=" + queryId);
            }
            var state = newCandidateStateMachine(queryId, session, sql);
            if (!queries.reserveSubmission(queryId, state)) {
                throw new QueryRejectedException("Query submission already pending: queryId=" + queryId);
            }
            return state;
        } finally {
            queryLifecycleLock.readLock().unlock();
        }
    }

    private record StartedSubmission(QueryAsyncSubmission.Pending pending, QueryOperation operation,
            QuerySubmissionResult acceptanceReceipt) { }

    private void recordSubmissionFailure(String queryId, QueryStateMachine state, Throwable failure) {
        state.resolveOwnership(false);
        if (queries.get(queryId) != state) return;
        ResourceCloser.closeAll(failure,
                () -> failQuery(queryId, submissionError("QUERY_SUBMISSION_FAILED", failure),
                        "submission_failed"));
    }

    private static QueryFailure submissionError(String defaultCode, Throwable failure) {
        String code = failure instanceof PangrovaException domain ? domain.getErrorCode().getCode() : defaultCode;
        return new QueryFailure(code, failure.getClass().getSimpleName(), String.valueOf(failure.getMessage()));
    }

    private void finishSubmission(QueryOperation submission,
            String queryId, QueryStateMachine state, Throwable original) {
        try {
            if (submission != null) submission.close();
            if (state.isTerminal()) completeTerminalQuery(queryId, state, "submission_exited");
        } catch (RuntimeException | Error cleanup) {
            if (original == null) throw cleanup;
            if (original != cleanup) original.addSuppressed(cleanup);
        }
    }

    private StartedSubmission executeQuery(String queryId, String sql, QuerySession session,
            QueryStateMachine sm, QueryAcceptanceRequest acceptanceRequest,
            QueryExecutionPort.AdmittedOperation admittedOperation, SqlSessionState.Selection sqlSession,
            boolean authenticatedOrdinary, QueryJournalLifecyclePort.InternalScheduledQuery scheduled,
            BorrowedRead borrowed, Optional<ForegroundAuthenticationProof> foregroundProof) {
        var qualityParent = borrowed == null ? null : borrowed.grant();
        QuerySession enriched;
        boolean registered = false;
        QueryAcceptanceAdmission acceptanceAdmission = null;
        try {
            VerifiedTenant tenant = tenantAdmission == null ? null
                    : java.util.Objects.requireNonNull(tenantAdmission.resolveTenant(session.userIdentity(),
                            qualityParent == null ? tenantUsage : id -> qualityReadUsage(qualityParent, id)));
            String tenantId = tenant == null ? unscopedTenantId(session) : tenant.tenantId();
            if (authenticatedOrdinary || sqlSession != null) {
                requireForegroundTenant(session, tenant);
                if (tenant != null) tenant.requireCurrent();
            }
            boolean scopedRetry = authenticatedOrdinary && durableTenantCapacity && acceptanceRequest.explicitKey();
            if (tenant != null && sqlSession == null && !scopedRetry) tenant.requireQuota();
            if (acceptanceRequest != null && admittedOperation instanceof QueryExecutionPort.AdmittedWrite
                    && !tenantId.equals(session.tenantId())) {
                throw new QueryRejectedException("Accepted write requires the original authenticated tenant");
            }
            if (scheduled != null && (tenant == null || !tenantId.equals(session.tenantId()))) {
                throw new QueryRejectedException("Scheduled quality requires its original active tenant");
            }
            if (qualityParent != null && (!durableTenantCapacity || tenant == null
                    || !tenantId.equals(session.tenantId()))) {
                throw new QueryRejectedException("Quality read requires the original durable tenant");
            }
            sm.setTenantId(tenantId);
            enriched = session.withTenantId(tenantId);
            QueryJournalLifecyclePort.OrdinaryAdmission ordinary = null;
            SqlSessionAdmission.Request selected = null;
            if (sqlSession != null) {
                if (tenant == null) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
                var admitted = sqlSessionAdmission.admit(enriched, acceptanceRequest, sqlSession, foregroundProof,
                        sql, tenant);
                selected = admitted.original();
                if (admitted.replay().isPresent()) {
                    tenant.requireCurrent();
                    return replayAcceptance(queryId, sm, admitted.replay().orElseThrow(), tenant);
                }
                acceptanceRequest = admitted.acceptance();
                enriched = admitted.session();
                auditBridge.prepareSubmittedLineage(queryId, sm.getSql(), enriched, sm);
            } else if (authenticatedOrdinary) {
                ordinary = journalLifecycle.prepareOrdinary(enriched, acceptanceRequest, foregroundProof,
                        ordinaryRetry.installed());
                var scoped = ordinary.request();
                if (!scoped.principal().equals(acceptanceRequest.principal())
                        || !scoped.idempotencyKeyDigest().equals(acceptanceRequest.idempotencyKeyDigest())
                        || scoped.explicitKey() != acceptanceRequest.explicitKey()
                        || !java.util.Objects.equals(scoped.ownerEndpoint(), acceptanceRequest.ownerEndpoint())) {
                    throw new IllegalStateException("Ordinary admission changed the original request identity");
                }
                acceptanceRequest = scoped;
                if (scopedRetry) {
                    var previous = checkLocalQuota(tenant, ordinary);
                    if (previous.isPresent()) {
                        tenant.requireCurrent();
                        return replayWithFreshIdentity(queryId, sm, previous.orElseThrow(), scoped, enriched, true,
                                tenant);
                    }
                }
            }
            try {
                admission.checkThrottle(queryId, enriched);
            } catch (QueryRejectedException throttled) {
                lifecycleMetrics.recordRejection(AdmissionRejection.THROTTLED);
                throw throttled;
            }
            // Retiring a candidate still consumes durable execution history. Check the exact
            // authenticated receipt first. A miss never authorizes a write: accept() still
            // checks the winning operation under the acquired grant.
            if (scopedRetry && ordinary.verifiedTenantId().filter(tenant.tenantId()::equals).isPresent()) {
                tenant.requireCurrent();
                var previous = ordinary.retained();
                tenant.requireCurrent();
                if (previous.isPresent()) {
                    return replayWithFreshIdentity(queryId, sm, previous.orElseThrow(), acceptanceRequest,
                            enriched, true, tenant);
                }
            }
            QueryExecutionPort.Ownership ownership;
            try {
                if (tenant != null) tenant.requireCurrent();
                ownership = admitExecution(queryId, tenantId, tenant, sm, qualityParent);
            } catch (PangrovaException denied) {
                if (denied.getErrorCode() != PangrovaErrorCode.TENANT_QUOTA_EXCEEDED
                        || acceptanceRequest == null || !acceptanceRequest.explicitKey()) {
                    throw denied;
                }
                Optional<QueryAcceptance> retained;
                if (ordinary != null) {
                    retained = ordinary.retained();
                } else if (selected != null) {
                    retained = sqlSessionAdmission.retainedAcceptance(selected, enriched, acceptanceRequest, sql);
                } else {
                    retained = journalLifecycle.findAcceptance(
                            acceptanceRequest.principal(), acceptanceRequest.idempotencyKeyDigest());
                }
                var previous = retained.orElseThrow(() -> denied);
                if (tenant != null) tenant.requireCurrent();
                if (!previous.requestFingerprint().equals(acceptanceRequest.requestFingerprint())) {
                    throw new IdempotencyConflictException();
                }
                return replayWithFreshIdentity(
                        queryId, sm, previous, acceptanceRequest, enriched, authenticatedOrdinary, tenant);
            }
            sm.bindJournalGrant(ownership.anchor());
            if (tenant != null) tenant.requireCurrent();
            queryDispatcher.bindConnectorAuthority(sm, queryId);
            sm.resolveOwnership(true);
            applyPendingCancellation(queryId, sm);

            if (scheduled instanceof QueryJournalLifecyclePort.ScheduledMaterializationRefresh refresh) {
                journalLifecycle.queuedScheduledMaterialization(queryId, sql, enriched, sm,
                        ownership.anchor(), refresh);
                enriched = enriched.withMaintenanceStatementAuthority(refresh);
            } else if (scheduled instanceof QueryJournalLifecyclePort.ScheduledQualityRead quality) {
                journalLifecycle.queuedScheduledQuality(queryId, sql, enriched, sm,
                        ownership.anchor(), quality);
            } else if (scheduled != null) {
                throw new SecurityException("Unknown internal scheduled query workflow");
            } else if (acceptanceRequest == null) {
                journalLifecycle.queued(queryId, sm.getSql(), enriched, sm, ownership.anchor());
                if (borrowed != null) borrowed.manual().ifPresent(sm::bindManualQualityRead);
            } else {
                if (sqlSession != null) {
                    acceptanceAdmission = journalLifecycle.acceptSession(queryId, sql, enriched, sm,
                            acceptanceRequest, QueryAcceptance.DEFAULT_RETENTION_MS, ownership.anchor(), tenant);
                } else if (ordinary != null && admittedOperation instanceof RetainedFileWrite file) {
                    acceptanceAdmission = ordinary.acceptFile(sm, ownership.anchor(),
                            QueryAcceptance.DEFAULT_RETENTION_MS, Optional.ofNullable(tenant), file.authority());
                    if (acceptanceAdmission.newExecution()) {
                        enriched = enriched.withRetainedFileAuthority(file.authority());
                    }
                } else if (ordinary != null) {
                    acceptanceAdmission = ordinary.accept(sm, ownership.anchor(),
                            QueryAcceptance.DEFAULT_RETENTION_MS, Optional.ofNullable(tenant));
                } else {
                    acceptanceAdmission = journalLifecycle.accept(queryId, sm.getSql(), enriched, sm,
                            acceptanceRequest, QueryAcceptance.DEFAULT_RETENTION_MS, ownership.anchor());
                }
                if (!acceptanceAdmission.newExecution()) {
                    if (tenant != null) tenant.requireCurrent();
                    return replayWithFreshIdentity(queryId, sm, acceptanceAdmission.acceptance(), acceptanceRequest,
                            enriched, authenticatedOrdinary, tenant);
                }
            }

            registerCandidateStateMachine(queryId, sm, qualityParent);
            registered = true;
            if (!sm.isTerminal()) {
                enriched = enriched.withQueryAuthority(sm.connectorAuthority())
                        .withPublicationRevision(ownership.publicationRevision());
            }
            applyPendingCancellation(queryId, sm);
            acquireAdmissionHealthProbe(sm);
            incrementCounter(querySubmitCounter);
            lifecycleMetrics.observeRunningStart(sm);
            if (qualityParent != null && ownership.anchor() != null) {
                var child = ownership.anchor();
                boolean sameOwner = qualityParent.ownerId().equals(child.ownerId())
                        && qualityParent.ownerIncarnation().equals(child.ownerIncarnation());
                LOG.info("event=quality_read_admitted parentId={} childId={} sameOwner={} "
                                + "localActive={} tenantLimit={}",
                        qualityParent.executionId(), child.executionId(), sameOwner,
                        queries.tenantUsage(tenantId).concurrentQueries(), tenant.maxConcurrentQueries());
            }
            LOG.info("event=query_submitted queryId={}", queryId);
            auditBridge.emitAuditSubmitted(queryId, sm.getSql(), enriched, sm);
        } catch (RuntimeException | Error failure) {
            if (!registered && failure instanceof PangrovaException domain
                    && domain.getErrorCode() == PangrovaErrorCode.TENANT_QUOTA_EXCEEDED) {
                lifecycleMetrics.recordRejection(AdmissionRejection.TENANT_LIMIT);
            }
            sm.resolveOwnership(false);
            if (!registered && sm.hasJournalOwnership()) {
                registerCandidateStateMachine(queryId, sm, qualityParent);
                registered = true;
            }
            if (!registered) {
                throw failure;
            }
            ResourceCloser.closeAll(failure,
                    () -> failQuery(queryId, submissionError("QUERY_ADMISSION_FAILED", failure),
                            "admission_failed"));
            throw failure;
        }

        QueryOperation operation;
        try {
            applyPendingCancellation(queryId, sm);
            operation = queryDispatcher.enterQueryOperation(queryId);
            queries.releaseSubmission(queryId, sm);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure,
                    () -> failQuery(queryId, submissionError("QUERY_ADMISSION_FAILED", failure),
                            "admission_failed"));
            throw failure;
        }
        try {
            if (acceptanceAdmission != null
                    && !requiresCallbackResult(authenticatedOrdinary, acceptanceRequest, admittedOperation)) {
                enqueueAcceptedQuery(queryId, sql, enriched, sm, operation, admittedOperation);
                return new StartedSubmission(null, null, acceptanceAdmission.acceptance().receipt());
            }
            if (sm.isTerminal()) {
                return new StartedSubmission(QueryAsyncSubmission.Pending.completed(
                        buildResponse(queryId, sm, queryDispatcher.removeColumnNames(queryId))), operation,
                        null);
            }
            QueryAsyncSubmission.Pending pending = asyncSubmission != null
                    && !(admittedOperation instanceof InternalQueryWrite)
                    // A parent is already waiting inside the regular async executor; do not queue
                    // its private child behind itself or other waiting parents in that same pool.
                    && !(admittedOperation instanceof OriginalWitnessChildRead)
                    ? asyncSubmission.start(queryId, sql, enriched, sm, admittedOperation)
                    : executeQuerySync(queryId, sql, enriched, sm, admittedOperation);
            return new StartedSubmission(pending, operation, null);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, operation::close,
                    () -> failQuery(queryId, submissionError("INTERNAL_ERROR", failure), "dispatch_failed"));
            throw failure;
        }
    }

    private StartedSubmission replayAcceptance(String queryId, QueryStateMachine state, QueryAcceptance acceptance,
            VerifiedTenant tenant) {
        pendingCancellations.remove(queryId);
        state.resolveOwnership(false);
        state.releaseAdmission();
        admission.releaseThrottle(queryId);
        cleanupCandidate(queryId, state);
        queries.releaseSubmission(queryId, state);
        // Releasing a remote candidate may exhaust the membership observation.
        if (tenant != null) tenant.requireCurrent();
        return new StartedSubmission(null, null, acceptance.receipt());
    }

    private StartedSubmission replayWithFreshIdentity(String candidate, QueryStateMachine state,
            QueryAcceptance previous, QueryAcceptanceRequest request, QuerySession session,
            boolean authenticatedOrdinary, VerifiedTenant tenant) {
        if (authenticatedOrdinary && (!request.explicitKey()
                || !previous.principal().equals(request.principal())
                || !previous.idempotencyKeyDigest().equals(request.idempotencyKeyDigest())
                || !previous.requestFingerprint().equals(request.requestFingerprint()))) {
            throw new IdempotencyConflictException();
        }
        var replayed = replayAcceptance(candidate, state, previous, tenant);
        ordinaryRetry.offer(authenticatedOrdinary, previous, request, state.getSql(), session);
        return replayed;
    }

    private void applyPendingCancellation(String queryId, QueryStateMachine state) {
        if (pendingCancellations.remove(queryId) && !state.isTerminal()) {
            state.tryTransition(QueryState.CANCELLED);
        }
    }

    private void acquireAdmissionHealthProbe(QueryStateMachine state) {
        try {
            state.acquireAdmissionHealthProbe(admission::acquireHealthProbe);
        } catch (QueryRejectedException unhealthy) {
            lifecycleMetrics.recordRejection(AdmissionRejection.HEALTH_PROBE);
            throw unhealthy;
        }
    }

    private QueryAsyncSubmission.Pending executeQuerySync(String queryId, String sql,
            QuerySession session, QueryStateMachine state, QueryExecutionPort.AdmittedOperation admittedOperation) {
        QueryDispatchOutcome result = admittedOperation == null ? queryDispatcher.dispatch(state, sql, session)
                : admittedOperation.dispatch(state, session).toCompletableFuture().join();
        applyDispatchResult(queryId, state, result, false);
        return QueryAsyncSubmission.Pending.completed(
                buildResponse(queryId, state, queryDispatcher.removeColumnNames(queryId)));
    }

    private void enqueueAcceptedQuery(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryOperation admissionOperation,
            QueryExecutionPort.AdmittedOperation admittedOperation) {
        if (!state.isTerminal()) {
            if (asyncSubmission != null) {
                asyncSubmission.startAccepted(queryId, sql, session, state, admittedOperation,
                        (operation, failure) -> finishSubmission(operation, queryId, state, failure));
            } else {
                applyDispatchResult(queryId, state, queryDispatcher.dispatch(state, sql, session), false);
                queryDispatcher.removeColumnNames(queryId);
            }
        }
        // Queued work only acquires execution ownership once its callback starts.
        finishSubmission(admissionOperation, queryId, state, null);
    }

    private static Optional<QueryAcceptance> checkLocalQuota(VerifiedTenant tenant,
            QueryJournalLifecyclePort.OrdinaryAdmission request) {
        try {
            tenant.requireQuota();
            return Optional.empty();
        } catch (PangrovaException denied) {
            // Durable capacity alone does not prove that the selected receipt binds the tenant.
            if (denied.getErrorCode() != PangrovaErrorCode.TENANT_QUOTA_EXCEEDED
                    || request.verifiedTenantId().filter(tenant.tenantId()::equals).isEmpty()) {
                throw denied;
            }
            var previous = request.retained();
            if (previous.isEmpty()) throw denied;
            return previous;
        }
    }

    private void requireForegroundTenant(QuerySession session, VerifiedTenant tenant) {
        if (tenant == null) {
            if (durableTenantCapacity) throw new AuthorizationDeniedException("Missing active tenant membership");
            return;
        }
        String claim = session.userIdentity().attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant.tenantId())
                || session.tenantId() != null && !session.tenantId().equals(tenant.tenantId())) {
            throw new AuthorizationDeniedException("Foreground query requires its original active tenant");
        }
    }

    private TenantAdmissionPort.LocalUsage qualityReadUsage(ExecutionAnchor grant, String tenantId) {
        var parent = queries.get(grant.executionId());
        var issued = parent == null ? null : parent.journalGrant();
        if (issued == null || parent.isTerminal() || !parent.hasJournalOwnership()
                || !tenantId.equals(parent.getTenantId()) || issued.fencingToken() != grant.fencingToken()
                || !issued.ownerId().equals(grant.ownerId())
                || !issued.ownerIncarnation().equals(grant.ownerIncarnation())) {
            throw new QueryRejectedException("Quality read requires its live parent query");
        }
        var usage = tenantUsage.apply(tenantId);
        if (usage.concurrentQueries() < 1) {
            throw new QueryRejectedException("Quality parent has no local tenant reservation");
        }
        int queued = parent.getState() == QueryState.QUEUED ? 1 : 0;
        return new TenantAdmissionPort.LocalUsage(usage.concurrentQueries() - 1, usage.queuedQueries() - queued);
    }

    private QueryExecutionPort.Ownership admitExecution(String queryId, String tenantId,
            VerifiedTenant tenant, QueryStateMachine state, ExecutionAnchor qualityParent) {
        QueryExecutionPort.Ownership ownership;
        if (qualityParent != null) {
            ownership = queryDispatcher.acquireQualityRead(queryId, tenantId, qualityParent);
        } else if (durableTenantCapacity) {
            if (tenant == null) throw new IllegalStateException("Cluster admission requires a resolved tenant");
            ownership = queryDispatcher.acquireLimitedQueryOwnership(queryId, tenantId,
                    tenant.maxConcurrentQueries());
        } else {
            admission.checkCluster(queryId, tenant == null ? null : tenant.requireClusterContext(), state);
            ownership = queryDispatcher.acquireQueryOwnership(queryId, tenantId);
        }
        if (!ownership.acquired()) {
            lifecycleMetrics.recordRejection(AdmissionRejection.EXECUTION_OWNERSHIP_UNAVAILABLE);
            throw new QueryRejectedException(
                    "Failed to acquire query ownership for queryId=" + queryId);
        }
        return ownership;
    }

    private QueryStateMachine newCandidateStateMachine(String queryId, QuerySession session, String sql) {
        QueryStateMachine sm = new QueryStateMachine(true, session != null && session.userIdentity() != null
                ? session.userIdentity().principal() : "anonymous");
        sm.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
        sm.setTransitionOperations(() -> () -> { });
        installShuffleTerminalSeal(sm);
        return sm;
    }

    private void registerCandidateStateMachine(String queryId, QueryStateMachine sm, ExecutionAnchor qualityParent) {
        QueryStateMachine existing = qualityParent == null ? queries.register(queryId, sm, () -> { })
                : queries.registerQualityRead(queryId, sm);
        if (existing != null) {
            throw new QueryRejectedException(
                    "Query already registered: queryId=" + queryId
                    + " state=" + existing.getState());
        }
        sm.setTransitionOperations(() -> queryDispatcher.enterQueryMetadataOperation(queryId));
    }

    private Throwable cleanupRejectedCandidate(String queryId, QueryStateMachine state, Throwable original) {
        // Drain and periodic retry must not perform query-ID scoped releases for
        // the same candidate concurrently, or for a candidate already retired.
        if (!candidateCleanupClaims.add(state)) return null;
        try {
            if (queries.pendingSubmission(queryId) != state) return null;
            return cleanupClaimedCandidate(queryId, state, original);
        } finally {
            candidateCleanupClaims.remove(state);
        }
    }

    private Throwable cleanupClaimedCandidate(String queryId, QueryStateMachine state, Throwable original) {
        Throwable cleanupFailure = null;
        try {
            state.releaseAdmission();
        } catch (RuntimeException | Error rejected) {
            cleanupFailure = rejected;
        }
        try {
            admission.releaseThrottle(queryId);
        } catch (RuntimeException | Error rejected) {
            if (cleanupFailure == null) cleanupFailure = rejected;
            else cleanupFailure.addSuppressed(rejected);
        }
        if (cleanupFailure == null && queries.get(queryId) == null) {
            try {
                cleanupCandidate(queryId, state);
            } catch (RuntimeException | Error rejected) {
                cleanupFailure = rejected;
            }
        }
        if (cleanupFailure == null) {
            pendingCandidateCleanup.remove(queryId, state);
            queries.releaseSubmission(queryId, state);
            return null;
        }
        pendingCandidateCleanup.put(queryId, state);
        if (original != null) original.addSuppressed(cleanupFailure);
        if (cleanupFailure instanceof Error error) throw error;
        return cleanupFailure;
    }

    private void retryPendingCandidateCleanups() {
        for (var entry : pendingCandidateCleanup.entrySet()) {
            try {
                cleanupRejectedCandidate(entry.getKey(), entry.getValue(), null);
            } catch (RuntimeException failure) {
                LOG.warn("event=query_candidate_cleanup_retry_failed queryId={}", entry.getKey(), failure);
            }
        }
    }

    private void cleanupCandidate(String queryId, QueryStateMachine state) {
        if (state.hasConnectorAuthority() && !queryDispatcher.tryCleanupUnadmittedQuery(queryId)) {
            throw new IllegalStateException("Candidate issuance cleanup is not complete: " + queryId);
        }
        releaseQueryOwnership(queryId, state.journalGrant(), Optional.empty());
        if (state.hasConnectorAuthority()) queryDispatcher.retireQueryIssuance(queryId);
    }

    private void applyDispatchResult(String queryId, QueryStateMachine sm, QueryDispatchOutcome result) {
        applyDispatchResult(queryId, sm, result, true);
    }

    private void applyDispatchResult(String queryId, QueryStateMachine sm, QueryDispatchOutcome result,
            boolean completeFinished) {
        java.util.Objects.requireNonNull(result, "dispatch outcome");
        switch (result.resultDisposition()) {
            case STREAM -> {
                sm.setResultEndpoint(result.resultEndpoint());
                if (sm.takeDeferredStreamCompletion() && queries.get(queryId) == sm) {
                    onAllTasksFinished(queryId);
                    return;
                }
            }
            case NONE -> sm.markNoResult();
            case PENDING -> { }
            default -> throw new IllegalArgumentException(
                    "Unknown result disposition: " + result.resultDisposition());
        }
        if (completeFinished && sm.getState() == QueryState.FINISHED) {
            completeFinishedQuery(queryId, sm);
        }
    }

    private static String unscopedTenantId(QuerySession session) {
        return session.tenantId() == null || session.tenantId().isBlank() ? "default" : session.tenantId();
    }

    /** Uses the durable execution grant as the sole owner of tenant concurrency slots. */
    public void enableDurableTenantCapacity() { durableTenantCapacity = true; }

    /** Apply the same live membership and local limits to a scheduler-owned execution. */
    public VerifiedTenant scheduledTenant(org.pangrova.security.api.identity.UserIdentity owner) {
        if (!durableTenantCapacity || tenantAdmission == null) {
            throw new IllegalStateException("Scheduling requires an authoritative tenant quota");
        }
        return tenantAdmission.resolveTenant(owner, tenantUsage);
    }

    public void setClusterAdmissionController(
            org.pangrova.scheduler.api.admission.ClusterAdmissionController controller) {
        admission.setClusterController(controller);
    }

    /** Resolve the authenticated caller before touching the registry or suspending a status observer. */
    public QueryAccess readAccess(String principal, String tenantClaim) {
        var access = tenantAdmission == null ? QueryAccess.byPrincipal(principal)
                : tenantAdmission.readAccess(principal, tenantClaim);
        if (!access.principal().equals(principal == null ? "anonymous" : principal)) {
            throw new AuthorizationDeniedException("Query visibility principal differs from the caller");
        }
        access.requireCurrent();
        return access;
    }

    /** Cancels only the exact visible resident, never a replacement or a pending submission sharing its id. */
    public boolean cancelResident(String queryId, QueryStateMachine owner, QueryAccess access) {
        if (!access.permits(owner) || queries.get(queryId) != owner) return false;
        access.requireCurrent();
        return cancelRegistered(queryId, owner);
    }

    /** Requests cancellation and completes terminal effects for the query. */
    @Override
    public boolean cancelQuery(String queryId) {
        QueryStateMachine pending = queries.pendingSubmission(queryId);
        if (pending != null) {
            pendingCancellations.add(queryId);
            boolean cancelled = pending.tryTransition(QueryState.CANCELLED);
            pendingCancellations.remove(queryId);
            return cancelled || pending.getState() == QueryState.CANCELLED;
        }
        return cancelRegistered(queryId, queries.get(queryId));
    }

    private boolean cancelRegistered(String queryId, QueryStateMachine registered) {
        boolean cancelled = registered != null && registered.tryTransition(QueryState.CANCELLED);
        if (registered != null) {
            if (cancelled) {
                completeTerminalQuery(queryId, registered, "user_cancelled");
            } else if (registered.getState() == QueryState.CANCELLED) {
                completeTerminalQuery(queryId, registered, "user_cancelled");
            }
        }
        return cancelled;
    }

    @Override
    public Optional<QueryState> getQueryState(String queryId) {
        QueryStateMachine sm = queries.get(queryId);
        return sm != null ? Optional.of(sm.getState()) : Optional.empty();
    }

    /** Looks up local state, then the durable journal when no local owner exists. */
    public Optional<QueryState> getQueryStateWithJournalFallback(String queryId) {
        Optional<QueryState> local = getQueryState(queryId);
        if (local.isPresent()) {
            return local;
        }
        return journalLifecycle.lookup(queryId);
    }

    /** One scoped history lookup for the explicit journal diagnostic path. */
    public Optional<QueryState> getHistoricalQueryState(String queryId, String principal, String tenantClaim) {
        if (principal == null || principal.isBlank()) return Optional.empty();
        return journalLifecycle.lookupForPrincipal(queryId, principal, tenantClaim);
    }

    /** Refreshes a formerly local observation after its original grant was handed off. */
    public QueryStateMachine.Status observeOwnerStatus(String queryId, QueryStateMachine owner) {
        var current = owner.status();
        if (current.drained() || !owner.physicalCleanupApplied()) return current;
        owner.refreshPhysicalRetirement(() -> queryDispatcher.isQueryRetired(queryId));
        return owner.status();
    }

    /** Resolves an authenticated receipt after a live owner cannot answer. */
    public Optional<org.pangrova.query.api.journal.QueryStateJournalReader.ReceiptRecovery> recoverReceipt(
            String queryId, String principal, String ticket) {
        return recoverReceipt(queryId, principal, ticket, null);
    }

    public Optional<org.pangrova.query.api.journal.QueryStateJournalReader.ReceiptRecovery> recoverReceipt(
            String queryId, String principal, String ticket, String tenantClaim) {
        return journalLifecycle.recoverReceipt(queryId, principal, ticket, tenantClaim);
    }

    public void setLocalCoordinatorId(String coordinatorId) {
        journalLifecycle.setOwner(coordinatorId);
    }

    public Optional<ResultEndpoint> getResultEndpoint(String queryId) {
        QueryStateMachine sm = queries.get(queryId);
        return sm != null ? sm.getResultEndpoint() : Optional.empty();
    }

    /** Only the exact joined owner may prepare a read window before the cohort has committed. */
    @org.pangrova.common.api.annotation.Internal
    public QueryStateMachine taskAdmissionState(String queryId) {
        var active = queries.get(queryId);
        if (active != null) return active;
        var pending = queries.pendingSubmission(queryId);
        return pending != null && pending.hasJoinedTerminal() ? pending : null;
    }

    public QueryStateMachine getStateMachine(String queryId) {
        return queries.get(queryId);
    }

    /**
     * Executes a control-plane write on the caller's bounded executor. The caller owns its lease
     * through publication, so a readiness receipt alone cannot settle this operation.
     */
    @org.pangrova.common.api.annotation.Internal
    public void executeInternalWrite(QuerySession session, String sql,
            java.util.function.Consumer<org.pangrova.query.dispatch.StatementExecutionContext> write) {
        var operation = new InternalQueryWrite(session.tenantId(), journalLifecycle, write);
        var result = startSubmission(session.queryId(), sql, session, null, operation)
                .receipt().toCompletableFuture().join();
        if (result.state() != QueryState.FINISHED) {
            throw new QueryRejectedException("Internal write did not finish: " + result.state());
        }
    }

    /** Registers a query state under the current lifecycle gate. */
    public void registerStateMachine(String queryId, QueryStateMachine sm) {
        if (!publishOwnedStateMachine(queryId, sm)) return;
        var operation = queryDispatcher.enterQueryMetadataOperation(queryId);
        try {
            if (!sm.hasJournalOwnership() && journalLifecycle.hasLatestEvent(queryId)) {
                sm.retainJournalOwnership();
            }
            if (sm.isTerminal()) sm.claimTerminalEffects();
        } finally {
            operation.close();
        }
        if (sm.isTerminal()) completeTerminalQuery(queryId, sm, "registered_terminal");
    }

    private boolean publishOwnedStateMachine(String queryId, QueryStateMachine state) {
        queryLifecycleLock.readLock().lock();
        try {
            if (draining) throw new QueryRejectedException(DRAIN_REJECTION_MESSAGE);
            synchronized (state) {
                state.setTransitionOperations(() -> queryDispatcher.enterQueryMetadataOperation(queryId));
                installShuffleTerminalSeal(state);
                return queries.register(queryId, state, () -> {
                    if (state.isTerminal()) queryDispatcher.openQueryIssuance(queryId);
                    else queryDispatcher.bindConnectorAuthority(state, queryId);
                }) == null;
            }
        } finally {
            queryLifecycleLock.readLock().unlock();
        }
    }

    public org.pangrova.query.lifecycle.QueryStateJournalPort getStateJournal() {
        return journalLifecycle;
    }

    public int getActiveQueryCount() {
        return queries.outstandingCount();
    }

    /** Opens or seals query admission while holding the lifecycle write lock. */
    public void setAcceptingQueries(boolean accepting) {
        queryLifecycleLock.writeLock().lock();
        try {
            this.draining = !accepting;
        } finally {
            queryLifecycleLock.writeLock().unlock();
        }
    }

    /** Waits for actual execution and dependent cleanup, not merely logical termination. */
    public boolean awaitAllQueries(long timeoutMs) {
        setAcceptingQueries(false);
        return queries.awaitDrain(timeoutMs, this::retryPendingCleanup);
    }

    /** Returns query IDs whose physical cleanup remains outstanding. */
    public Set<String> getActiveQueryIds() {
        return queries.outstandingIds();
    }

    public Map<String, QueryStateMachine> getStateMachines() {
        return queries.snapshot();
    }

    /** Returns a bounded newest-first page of local query membership without copying the registry. */
    public QueryRegistry.QueryPage pageStateMachines(Predicate<QueryStateMachine> filter, int offset, int limit) {
        return queries.page(filter, offset, limit);
    }

    public int cleanupTerminalQueries(Duration retention) {
        return cleanupScheduler.cleanupTerminalQueries(retention);
    }

    public void startPeriodicCleanup(ScheduledExecutorService executor,
                                     Duration retention, Duration interval) {
        cleanupScheduler.startPeriodicCleanup(executor, Runnable::run, retention, interval);
    }

    public void startPeriodicCleanup(ScheduledExecutorService timer,
                                     Executor cleanupExecutor,
                                     Duration retention, Duration interval) {
        cleanupScheduler.startPeriodicCleanup(timer, cleanupExecutor, retention, interval);
        terminalCleanup.startRetryDispatch(timer, cleanupExecutor);
    }

    public void startReaderPinRenewal(ScheduledExecutorService timer, Executor renewalExecutor) {
        readerPinRenewal.ifPresent(renewal -> renewal.start(timer, renewalExecutor));
    }

    public void stopPeriodicCleanup() {
        readerPinRenewal.ifPresent(ReaderPinRenewal::close);
        terminalCleanup.stopRetryDispatch();
        cleanupScheduler.stopPeriodicCleanup();
    }

    /** Dispatches only the already-prepared original read; its journal owner decides whether to commit. */
    @FunctionalInterface
    @org.pangrova.common.api.annotation.Internal
    public interface RecoveredReadDispatch {
        CompletionStage<?> dispatch(QueryStateMachine state, Runnable afterCommit,
                java.util.function.Consumer<ResultEndpoint> resultReady);
    }

    /** Attaches a local lifetime to the original admission without inserting a new query or taking a new slot. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<Boolean> continueRecoveredRead(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            RecoveredReadDispatch dispatch, Predicate<ExecutionAnchor> cleanup) {
        java.util.Objects.requireNonNull(dispatch, "recovered dispatch");
        java.util.Objects.requireNonNull(cleanup, "recovered cleanup");
        String queryId = claim.executionId();
        var session = retry.session();
        if (!queryId.equals(retry.original().receipt().queryId()) || !queryId.equals(session.queryId())
                || !retry.request().explicitKey() || session.sqlSessionAdmission().isPresent()
                || session.userIdentity() == null || session.tenantId() == null || session.tenantId().isBlank()
                || !retry.original().principal().equals(session.userIdentity().principal())
                || !retry.original().principal().equals(retry.request().principal())
                || !retry.original().idempotencyKeyDigest().equals(retry.request().idempotencyKeyDigest())
                || !retry.original().requestFingerprint().equals(retry.request().requestFingerprint())) {
            throw new IllegalArgumentException("Recovered read requires its original authenticated admission");
        }
        var state = reserveCandidate(queryId, retry.sql(), session);
        if (state == null) return java.util.concurrent.CompletableFuture.completedFuture(false);
        var committed = new java.util.concurrent.atomic.AtomicBoolean();
        var issued = new java.util.concurrent.CompletableFuture<Boolean>();
        CompletionStage<?> operation;
        try {
            state.setTenantId(session.tenantId());
            state.bindJournalGrant(claim);
            state.bindJoinedResultCleanup(() -> cleanup.test(claim));
            if (journalLifecycle instanceof QueryJournalLifecyclePort.JoinedReadJournal joined) {
                joined.bindJoinedTerminal(state, retry.request(), session.tenantId());
            }
            queryDispatcher.bindConnectorAuthority(state, queryId);
            state.resolveOwnership(true);
            state.tryTransition(QueryState.PLANNING);
            state.tryTransition(QueryState.SCHEDULING);
            state.markReadOnlyTaskExecution();
            state.requireStreamResultBeforeFinish();
            operation = dispatch.dispatch(state, () -> {
                registerRecoveredRead(queryId, state, committed);
                issued.complete(true);
            }, endpoint -> publishRecoveredResult(claim, state, endpoint));
        } catch (RuntimeException | LinkageError failure) {
            operation = java.util.concurrent.CompletableFuture.failedFuture(failure);
        }
        operation.whenComplete((ignored, failure) -> {
            try {
                issued.complete(finishRecoveredDispatch(queryId, state, committed.get(), failure));
            } catch (RuntimeException | Error exitFailure) {
                if (!issued.completeExceptionally(exitFailure)) {
                    LOG.warn("event=recovered_dispatch_exit_pending queryId={}", queryId, exitFailure);
                }
            }
        });
        return issued.minimalCompletionStage();
    }

    private void registerRecoveredRead(String queryId, QueryStateMachine state,
            java.util.concurrent.atomic.AtomicBoolean committed) {
        if (!committed.compareAndSet(false, true)) {
            throw new IllegalStateException("Recovered read issuance already committed");
        }
        state.retainJournalOwnership();
        // This publication belongs to an existing reservation even if graceful drain started meanwhile.
        registerCandidateStateMachine(queryId, state, null);
        queries.releaseSubmission(queryId, state);
    }

    private boolean finishRecoveredDispatch(String queryId, QueryStateMachine state, boolean committed,
            Throwable failure) {
        if (!committed || queries.get(queryId) != state) {
            pendingRecoveryCleanup.put(queryId, state);
            cleanupLocalRecovery(queryId, state);
            if (failure != null) throw new CompletionException(failure);
            if (committed) throw new IllegalStateException("Durably issued result has no local registry owner");
            return false;
        }
        if (failure != null) {
            failQuery(queryId, submissionError("RECOVERED_RESULT_DISPATCH_FAILED", failure),
                    "recovered_result_dispatch_failed");
        }
        // Durable issuance owns retirement now, even if its Worker send failed.
        return true;
    }

    private void cleanupLocalRecovery(String queryId, QueryStateMachine state) {
        if (!candidateCleanupClaims.add(state)) return;
        try {
            if (pendingRecoveryCleanup.get(queryId) != state) return;
            if (state.hasConnectorAuthority()) {
                if (!queryDispatcher.tryCleanupUnadmittedQuery(queryId)) return;
                queryDispatcher.retireQueryIssuance(queryId);
            }
            pendingRecoveryCleanup.remove(queryId, state);
            queries.releaseSubmission(queryId, state);
        } finally {
            candidateCleanupClaims.remove(state);
        }
    }

    /** Publishes the real endpoint for the registered continuation of the original execution. */
    @org.pangrova.common.api.annotation.Internal
    public void publishRecoveredResult(ExecutionAnchor claim, QueryStateMachine state, ResultEndpoint endpoint) {
        String queryId = claim.executionId();
        if (queries.get(queryId) != state || !state.hasJournalOwnership()
                || !state.hasReadOnlyTaskExecution() || !claim.equals(state.journalGrant())
                || state.isTerminal()) {
            throw new IllegalStateException("Recovered stream has no registered original owner");
        }
        state.tryTransition(QueryState.RUNNING);
        applyDispatchResult(queryId, state, QueryDispatchOutcome.stream(endpoint));
    }

    /** Applies logical completion after all task and write effects are ready. */
    public void onAllTasksFinished(String queryId) {
        QueryStateMachine sm = queries.get(queryId);
        if (sm == null || sm.deferStreamCompletion()) {
            return;
        }
        if (sm.getState() == QueryState.FINISHED) {
            completeFinishedQuery(queryId, sm);
            return;
        }
        if (sm.signalNativeWriteCompletedForControlPlane()) {
            return;
        }
        sm.tryTransition(QueryState.RUNNING);
        sm.tryTransition(QueryState.FINISHING);
        if (!sm.tryTransition(QueryState.FINISHED)) {
            return;
        }
        completeFinishedQuery(queryId, sm);
    }

    private void completeFinishedQuery(String queryId, QueryStateMachine sm) {
        completeTerminalQuery(queryId, sm, "all_tasks_finished");
    }

    private void completeTerminalQuery(String queryId, QueryStateMachine sm, String reason) {
        terminalCleanup.complete(queryId, sm, reason);
    }

    private void appendTerminalJournal(QueryTerminalCleanup.Context context) {
        journalLifecycle.terminal(context);
    }

    private void emitTerminalEvents(QueryTerminalCleanup.Context context) { terminalEvents.emit(context); }

    private void releasePhysicalQuery(QueryTerminalCleanup.Context context) {
        readerPinLifecycle.ifPresent(lifecycle -> lifecycle.release(context.queryId()));
        var state = context.state();
        var grant = state.journalGrant();
        // A bound journal is retired by the execution authority itself. The
        // separate durable journal predicate is only for admissions it owns.
        var retireJournal = grant != null && state.hasJournalOwnership() && !state.hasJournalPublisher()
                ? durableRetirement : Optional.<Predicate<ExecutionAnchor>>empty();
        if (retireJournal.isEmpty() && !state.hasJournalPublisher()) {
            journalLifecycle.purgeLocal(context.queryId(), state);
        }
        state.releaseAdmission();
        admission.releaseThrottle(context.queryId());
        // The joined cleanup callback owns successor retirement. A second fresh-owner
        // release could otherwise attempt to exit the predecessor's Coordinator marker.
        boolean retired = state.hasJoinedTerminal() ? queryDispatcher.isQueryRetired(context.queryId())
                : releaseQueryOwnership(context.queryId(), grant, retireJournal);
        queryDispatcher.retireQueryIssuance(context.queryId());
        queries.complete(context.queryId(), context.state(), retired);
    }

    private boolean releaseQueryOwnership(String queryId, ExecutionAnchor grant,
            Optional<Predicate<ExecutionAnchor>> retireJournal) {
        if (grant != null) return queryDispatcher.releaseIssuedQueryOwnership(grant, retireJournal);
        queryDispatcher.releaseQueryOwnership(queryId);
        return true;
    }

    /** Advances exact-attempt seals even when their query is still running. */
    public void retryPendingTaskCancellations() {
        queryDispatcher.retryPendingCancels();
    }

    public void retryPendingTerminalCompletions() {
        readerPinRenewal.ifPresent(ReaderPinRenewal::renewDue);
        retryPendingCleanup();
    }

    private void retryPendingCleanup() {
        retryPendingCandidateCleanups();
        pendingRecoveryCleanup.forEach((id, state) -> {
            try {
                cleanupLocalRecovery(id, state);
            } catch (RuntimeException failure) {
                LOG.warn("event=recovered_query_local_cleanup_retry_failed queryId={}", id, failure);
            }
        });
        terminalCleanup.retryPending();
    }

    public void onTaskFailed(String queryId, QueryFailure error) {
        failQuery(queryId, error, "task_failed");
    }

    /** Timeout selection and terminal transition share the actual query owner. */
    @Override
    public void timeoutQueriesCreatedBy(java.time.Instant deadline, Duration timeout) {
        java.util.Objects.requireNonNull(deadline, "deadline");
        java.util.Objects.requireNonNull(timeout, "timeout");
        queries.forEach((queryId, state) -> {
            if (state.isTerminal() || state.getCreatedAt().isAfter(deadline)) return;
            QueryFailure error = new QueryFailure("QUERY_TIMEOUT", "TIMEOUT",
                    "Query " + queryId + " exceeded timeout of " + timeout);
            // Retain this observed lifetime. A concurrent winner owns its terminal
            // path; never look up a later registration by query ID to apply timeout.
            if (state.tryTransitionToFailed(error)) {
                lifecycleMetrics.recordTimeout();
                completeTerminalQuery(queryId, state, "query_timeout");
                LOG.warn("event=query_timeout queryId={} timeout={} delegated=true", queryId, timeout);
            }
        });
    }

    private void failQuery(String queryId, QueryFailure error, String reason) {
        QueryStateMachine sm = queries.get(queryId);
        if (sm == null) {
            return;
        }
        if (!sm.isTerminal()) {
            if (!sm.tryTransitionToFailed(error)
                    && sm.getState() != QueryState.FAILED) {
                return;
            }
        } else if (sm.getState() != QueryState.FAILED) {
            return;
        }
        completeTerminalQuery(queryId, sm, reason);
    }

    /** Returns the query's recorded error when present. */
    public Optional<QueryFailure> getQueryError(String queryId) {
        QueryStateMachine sm = queries.get(queryId);
        if (sm == null) {
            return Optional.empty();
        }
        return sm.getError();
    }

    public void emitTableAccessedAudit(String queryId, String catalog, String schema,
                                       String table, QuerySession session) {
        auditBridge.emitTableAccessedAudit(queryId, catalog, schema, table, session);
    }

    private static QuerySubmissionResult buildResponse(
            String queryId, QueryStateMachine sm, List<String> columnNames) {
        var status = sm.status();
        return new QuerySubmissionResult(queryId, status.state(), status.disposition(),
                status.endpoint(), columnNames, sm.branchSelection(), null);
    }
}
