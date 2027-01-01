package org.pangrova.query.lifecycle;

import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.StageState;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.lifecycle.QueryOperation;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.BranchSelection;

/**
 * Single state-transition owner for query lifecycle.
 * Terminal states: FINISHED, FAILED, CANCELLED.
 *
 * <p>Reserves transitions under its monitor, performs journal/fencing callbacks outside
 * that monitor, then publishes state and readiness. Connector operation admission uses
 * the same reservation boundary. Failed durable recording does not publish a terminal state.</p>
 *
 * <p>Internal lifecycle collaborators install callbacks before query publication and
 * record cleanup only after the corresponding physical owner has released resources.
 * Public visibility permits cross-module engine use; this is not a provider SPI or a
 * second journal authority. Maintains a Stage state aggregation view for progress queries.</p>
 */
@ThreadSafe
@org.pangrova.common.api.annotation.Internal
public class QueryStateMachine {

    private static final Map<QueryState, Set<QueryState>> TRANSITIONS = Map.of(
            QueryState.QUEUED, Set.of(QueryState.PLANNING, QueryState.FAILED, QueryState.CANCELLED),
            QueryState.PLANNING, Set.of(QueryState.SCHEDULING, QueryState.FAILED, QueryState.CANCELLED),
            QueryState.SCHEDULING, Set.of(QueryState.RUNNING, QueryState.FAILED, QueryState.CANCELLED),
            QueryState.RUNNING, Set.of(QueryState.FINISHING, QueryState.FAILED, QueryState.CANCELLED),
            QueryState.FINISHING, Set.of(QueryState.FINISHED, QueryState.FAILED),
            QueryState.FINISHED, Set.of(),
            QueryState.FAILED, Set.of(),
            QueryState.CANCELLED, Set.of()
    );

    private volatile Status status =
            new Status(0, QueryState.QUEUED, null, ResultDisposition.PENDING, null, false, null, null);
    private Map<QueryWaitTarget, Set<CompletableFuture<Status>>> statusWaiters;
    private final Instant createdAt = Instant.now();
    @GuardedBy("this")
    private String tenantId;
    @GuardedBy("this")
    private QueryRegistry tenantUsageRegistry;
    private final String auditPrincipal;
    private volatile String sql;
    private volatile QueryAuditRecord terminalAudit;
    private volatile BranchSelection branchSelection;
    private volatile org.pangrova.connector.api.write.CommittedWrite committedWrite;
    private volatile Instant executionStartedAt;

    /** Milliseconds from submission until the query first reached RUNNING, or null while it never ran. */
    public Long queuedTimeMs() {
        Instant started = executionStartedAt;
        return started == null ? null : java.time.Duration.between(createdAt, started).toMillis();
    }

    /**
     * Records what this query's distributed commit published. Called by the commit owner before the query
     * reaches its terminal state, because a client polling a finished query must be able to read the same
     * evidence the commit acted on rather than a re-derived estimate.
     */
    public void recordCommittedWrite(org.pangrova.connector.api.write.CommittedWrite write) {
        java.util.Objects.requireNonNull(write, "committed write evidence must not be null");
        if (isTerminal()) {
            // A late record would never reach a published status, so a client would silently read no counts.
            throw new IllegalStateException(
                    "Cannot record commit evidence after the query reached " + status.state());
        }
        committedWrite = write;
    }

    public org.pangrova.connector.api.write.CommittedWrite committedWrite() {
        return committedWrite;
    }

    /** Check the exact journal budget before exposing a branch selection to this query's caller. */
    public void selectBranch(BranchSelection selection) {
        java.util.Objects.requireNonNull(selection);
        var writer = journalPublisher;
        if (writer != null) writer.terminal().requireBranchCapacity(selection);
        this.branchSelection = selection;
    }

    public BranchSelection branchSelection() {
        return branchSelection;
    }
    private final CompletableFuture<ResultEndpoint> resultEndpointReady =
            new CompletableFuture<>();
    private final CompletableFuture<Void> writeDispatchReady = new CompletableFuture<>();
    private final CompletableFuture<QueryState> terminalStateReady = new CompletableFuture<>();
    private final CompletableFuture<QueryState> nativeWriteCompletionReady = new CompletableFuture<>();
    private volatile boolean controlPlaneWriteFinalization;
    private volatile boolean readOnlyTaskExecution;
    private final AtomicBoolean terminalEffectsApplied = new AtomicBoolean();
    @GuardedBy("this")
    private boolean runningObservationClaimed;
    @GuardedBy("this")
    private boolean runningObservationReleased;
    @GuardedBy("this")
    private long runningObservedAtNanos;
    private final AtomicBoolean retirementCheckInProgress = new AtomicBoolean();
    private volatile boolean physicalCleanupApplied;
    private boolean retirementConfirmed;
    private final AtomicBoolean journalOwnership = new AtomicBoolean();
    private volatile Runnable admissionRelease;
    @GuardedBy("this")
    private boolean admissionHealthProbe;
    private volatile boolean lineageStartCommitted;
    private final AtomicReference<org.pangrova.query.api.lineage.QueryLineageFact> lineageStart =
            new AtomicReference<>();
    private final AtomicReference<org.pangrova.query.api.lineage.QueryLineageFact> lineageTerminal =
            new AtomicReference<>();
    private org.pangrova.query.api.lineage.QueryLineageMetadata lineageMetadata =
            org.pangrova.query.api.lineage.QueryLineageMetadata.empty();

    @GuardedBy("this")
    private java.util.Optional<org.pangrova.connector.api.metadata.table.QualifiedTableName> emptyReadTarget =
            java.util.Optional.empty();

    /** Holds authorized plan lineage for the full query lifetime, independent of diagnostic cache eviction. */
    public synchronized void bindLineageMetadata(
            org.pangrova.query.api.lineage.QueryLineageMetadata metadata) {
        bindLineageMetadata(metadata, java.util.Optional.empty());
    }

    /** Bind any explicitly empty, physically owned single target with the same authorized plan. */
    public synchronized void bindLineageMetadata(
            org.pangrova.query.api.lineage.QueryLineageMetadata metadata,
            java.util.Optional<org.pangrova.connector.api.metadata.table.QualifiedTableName> emptyTarget) {
        java.util.Objects.requireNonNull(metadata, "metadata");
        if (connectorAdmissionClosed() || lineageTerminal.get() != null) {
            throw new java.util.concurrent.CancellationException("Query lineage admission has closed");
        }
        emptyReadTarget = java.util.Objects.requireNonNull(emptyTarget);
        lineageMetadata = metadata;
    }

    /** The original connector's explicit empty selection, independent of whether any split reported a revision. */
    public synchronized java.util.Optional<org.pangrova.connector.api.metadata.table.QualifiedTableName>
            emptyReadTarget() {
        return emptyReadTarget;
    }

    /** Returns the immutable authorized plan lineage retained by this query owner. */
    public synchronized org.pangrova.query.api.lineage.QueryLineageMetadata lineageMetadata() {
        return lineageMetadata;
    }

    /** Retains the first exact fact for a phase so journal and audit retries share its identity. */
    public synchronized org.pangrova.query.api.lineage.QueryLineageFact freezeLineage(
            LineageEventType phase,
            java.util.function.Supplier<org.pangrova.query.api.lineage.QueryLineageFact> create) {
        var slot = phase == LineageEventType.START
                ? lineageStart : lineageTerminal;
        var retained = slot.get();
        if (retained == null) {
            var candidate = java.util.Objects.requireNonNull(create.get(), "lineage fact");
            if (candidate.phase() != phase) throw new IllegalArgumentException("Lineage phase changed");
            slot.compareAndSet(null, candidate);
            retained = slot.get();
        }
        if (retained.phase() != phase) throw new IllegalStateException("Query has a different frozen terminal fact");
        return retained;
    }

    /** Returns the frozen submission fact, or null before the submission owner creates it. */
    public org.pangrova.query.api.lineage.QueryLineageFact lineageStart() { return lineageStart.get(); }

    /** A failed or uncertain append leaves the same frozen START for terminal cleanup.
     * The outbox enforces idempotence across concurrent submission and cancellation. */
    public void commitLineageStart(
            java.util.function.Consumer<org.pangrova.query.api.lineage.QueryLineageFact> append) {
        if (lineageStartCommitted) return;
        var start = lineageStart();
        if (start == null) throw new IllegalStateException("Query has no frozen START lineage fact");
        append.accept(start);
        lineageStartCommitted = true;
    }

    /** The frozen terminal fact contains the actual source revisions observed at dispatch. */
    public java.util.Optional<org.pangrova.query.api.lineage.QueryLineageFact> terminalLineage() {
        return java.util.Optional.ofNullable(lineageTerminal.get());
    }

    /** Admission owner installs its exact release obligation before attempting acquisition. */
    public void retainAdmissionRelease(Runnable release) { admissionRelease = release; }

    /** Clears the tentative release after admission confirms this request owns no reservation. */
    public void discardUnacquiredAdmission() { admissionRelease = null; }

    /** Serialized admission/cleanup owner releases the reservation; failure retains it for retry. */
    public void releaseAdmission() {
        Runnable release = admissionRelease;
        if (release != null) {
            release.run();
            admissionRelease = null;
        }
    }

    synchronized void bindTenantUsage(QueryRegistry registry) {
        if (physicalCleanupApplied) return;
        if (tenantUsageRegistry != null) {
            throw new IllegalStateException("Tenant usage is already registered");
        }
        if (tenantId != null) {
            registry.updateTenantUsage(tenantId, 1, status.state() == QueryState.QUEUED ? 1 : 0);
        }
        tenantUsageRegistry = registry;
    }

    /** Completes local cleanup once and publishes drain immediately when retirement also committed. */
    public boolean claimPhysicalCleanup(boolean retired) {
        StatusChange change = StatusChange.UNOBSERVED;
        synchronized (this) {
            if (physicalCleanupApplied) return false;
            if (retired || retirementConfirmed) change = publishPhysicalRetirement();
            if (tenantUsageRegistry != null && tenantId != null) {
                tenantUsageRegistry.updateTenantUsage(tenantId, -1, status.state() == QueryState.QUEUED ? -1 : 0);
            }
            tenantUsageRegistry = null;
            physicalCleanupApplied = true;
        }
        change.notifyWaiters();
        return true;
    }

    /** Marks global drain after the recovery transaction returned the execution reservation. */
    public void confirmPhysicalRetirement() {
        StatusChange change;
        synchronized (this) {
            if (status.drained()) return;
            if (!physicalCleanupApplied) {
                // A confirmed handoff can complete between the local release and registry cleanup.
                // Retain that proof, but publish drain only when both conditions hold.
                if (isTerminal()) retirementConfirmed = true;
                return;
            }
            change = publishPhysicalRetirement();
        }
        change.notifyWaiters();
    }

    /** Coalesces concurrent demand checks after local cleanup has handed off retirement. */
    public void refreshPhysicalRetirement(java.util.function.BooleanSupplier retired) {
        if (!physicalCleanupApplied || status.drained() || !retirementCheckInProgress.compareAndSet(false, true)) {
            return;
        }
        try {
            if (!status.drained() && retired.getAsBoolean()) confirmPhysicalRetirement();
        } finally {
            retirementCheckInProgress.set(false);
        }
    }

    private StatusChange publishPhysicalRetirement() {
        var previous = status;
        return publishStatus(previous.state(), previous.error(), previous.disposition(), previous.endpoint(), true);
    }

    /** Local ownership has drained, irrespective of a pending durable recovery. */
    public boolean physicalCleanupApplied() { return physicalCleanupApplied; }
    /** Journal owner records an accepted admission, including an outcome requiring confirmation. */
    public void retainJournalOwnership() { journalOwnership.set(true); }
    /** Whether this query retains responsibility for a potentially accepted journal admission. */
    public boolean hasJournalOwnership() { return journalOwnership.get(); }
    private volatile ExecutionAnchor journalGrant;

    /** Retains the immutable original grant for subsequent lifecycle recording and journal retirement. */
    public synchronized void bindJournalGrant(ExecutionAnchor grant) {
        if (joinedResultCleanup != null) throw new IllegalStateException("Recovered owner is already bound");
        journalGrant = grant;
    }

    public ExecutionAnchor journalGrant() { return journalGrant; }

    private volatile QueryJournalLifecyclePort.ManualQualityRead manualQualityRead;

    /** A borrowed child owns a local queued fact and a distinct anchor, never its parent's journal publisher. */
    public synchronized void bindManualQualityRead(QueryJournalLifecyclePort.ManualQualityRead read) {
        var parent = read.parent();
        if (manualQualityRead != null || journalPublisher != null || journalGrant == null || !hasJournalOwnership()
                || admissionJournalFact == null || admissionJournalFact.acceptance() != null
                || !journalGrant.executionId().equals(admissionJournalFact.queryId())
                || journalGrant.executionId().equals(parent.executionId())
                || !journalGrant.ownerId().equals(parent.ownerId())
                || !journalGrant.ownerIncarnation().equals(parent.ownerIncarnation())
                || journalGrant.fencingToken() <= parent.fencingToken()) {
            throw new IllegalStateException("Quality read requires the original borrowed child");
        }
        manualQualityRead = read;
    }

    public java.util.Optional<QueryJournalLifecyclePort.ManualQualityRead> manualQualityRead() {
        return java.util.Optional.ofNullable(manualQualityRead);
    }

    private volatile LiveReadCheckpointPermit liveReadCheckpointPermit;

    /** Installs only a confirmed original keyed admission, never a replayed receipt or a new execution. */
    public synchronized void bindLiveReadCheckpointPermit(LiveReadCheckpointPermit permit) {
        java.util.Objects.requireNonNull(permit);
        var original = admissionJournalFact;
        if (liveReadCheckpointPermit != null || journalGrant == null || !hasJournalOwnership()
                || original == null || original.acceptance() == null
                || !original.context().eventId().equals(permit.eventId())
                || !journalGrant.executionId().equals(original.queryId())) {
            throw new IllegalStateException("Live read checkpoint requires the original accepted journal fact");
        }
        liveReadCheckpointPermit = permit;
    }

    public java.util.Optional<LiveReadCheckpointPermit> liveReadCheckpointPermit() {
        return java.util.Optional.ofNullable(liveReadCheckpointPermit);
    }

    /** Bound callback for an immutable non-authorizing fact on the original journal. */
    public record LiveReadCheckpointPermit(java.util.UUID eventId, java.util.function.Predicate<byte[]> freeze,
            OriginalShuffleRecorder shuffle) {
        public LiveReadCheckpointPermit {
            java.util.Objects.requireNonNull(eventId, "eventId");
            java.util.Objects.requireNonNull(freeze, "freeze");
            java.util.Objects.requireNonNull(shuffle, "shuffle");
        }

        /** Admits a fact only on the original query admission and execution fence. */
        @FunctionalInterface
        public interface OriginalShuffleRecorder {
            boolean record(int stage, long epoch, byte[] registration, byte[] publication);
        }
    }

    private final List<QueryStateChangeListener> listeners = new CopyOnWriteArrayList<>();
    private volatile Runnable beforeTerminalTransition = () -> { };
    private volatile java.util.function.Supplier<QueryOperation> transitionOperations;
    private volatile JournalPublisher journalPublisher;

    /** A journal with a bounded event format must admit branch changes before they become visible. */
    @FunctionalInterface
    public interface TerminalPublisher extends java.util.function.Consumer<QueryStateEvent> {
        default void requireBranchCapacity(BranchSelection selection) {}

        default java.util.Optional<QueryJournalLifecyclePort.ScheduledQualityRead> scheduledQualityRead() {
            return java.util.Optional.empty();
        }

        default java.util.Optional<QueryJournalLifecyclePort.ScheduledMaterializationRefresh>
                scheduledMaterializationRefresh() {
            return java.util.Optional.empty();
        }

        default String acceptanceSha256() {
            throw new IllegalStateException("Journal has no original admission commitment");
        }
    }

    /** Only the original authority-bound publisher can identify a scheduled parent. */
    public java.util.Optional<QueryJournalLifecyclePort.ScheduledQualityRead> scheduledQualityRead() {
        var writer = journalPublisher;
        return writer == null ? java.util.Optional.empty() : writer.terminal().scheduledQualityRead();
    }

    /** A scheduled materialization binds its distinct original journal acceptance. */
    public java.util.Optional<QueryJournalLifecyclePort.ScheduledMaterializationRefresh>
            scheduledMaterializationRefresh() {
        var writer = journalPublisher;
        return writer == null ? java.util.Optional.empty() : writer.terminal().scheduledMaterializationRefresh();
    }

    private record JournalPublisher(ExecutionAnchor grant, java.util.function.Predicate<ExecutionAnchor> reserve,
            TerminalPublisher terminal, java.util.function.Consumer<ExecutionAnchor> exit) {}

    /** Bind dispatch, terminal publication and physical exit to the original accepted query. */
    public synchronized void bindJournalPublisher(QueryStateEvent accepted,
            java.util.function.Predicate<ExecutionAnchor> reserve,
            TerminalPublisher terminal, java.util.function.Consumer<ExecutionAnchor> exit) {
        java.util.Objects.requireNonNull(reserve, "reserve");
        java.util.Objects.requireNonNull(terminal, "terminal");
        java.util.Objects.requireNonNull(exit, "exit");
        if (journalGrant == null || !journalGrant.executionId().equals(accepted.queryId())
                || !QueryState.QUEUED.name().equals(accepted.state()) || accepted.acceptance() == null
                || !accepted.queryId().equals(accepted.acceptance().receipt().queryId())
                || admissionJournalFact != null || terminalJournalFact != null || hasJournalOwnership()) {
            throw new IllegalStateException("Journal publisher requires a new admission on the exact grant");
        }
        admissionJournalFact = accepted;
        journalPublisher = new JournalPublisher(journalGrant, reserve, terminal, exit);
        retainJournalOwnership();
    }

    /** Only the publisher installed for this original live admission can supply its commitment. */
    public synchronized String journalAcceptanceSha256(QueryStateEvent accepted) {
        if (journalPublisher == null || admissionJournalFact != accepted || !hasJournalOwnership()
                || terminalJournalFact != null || journalPublisher.grant() != journalGrant) {
            throw new IllegalStateException("No active admission for task selection");
        }
        return journalPublisher.terminal().acceptanceSha256();
    }

    public boolean hasJournalPublisher() {
        return journalPublisher != null;
    }

    /** A renewed grant cannot replace the admission bound at acceptance. Invoke the owner outside the monitor. */
    public boolean reserveJournalStatement() {
        JournalPublisher writer;
        synchronized (this) {
            writer = journalPublisher;
            if (writer == null || writer.grant() != journalGrant || !hasJournalOwnership()
                    || connectorAdmissionClosed()) {
                return false;
            }
        }
        return writer.reserve().test(writer.grant());
    }

    /** The original terminal event is frozen before invoking external IO. */
    public void publishJournalTerminal(QueryStateEvent terminal) {
        var writer = journalPublisher;
        if (writer == null || terminal == null || terminalJournalFact != terminal
                || !admissionJournalFact.queryId().equals(terminal.queryId())
                || !isTerminal() || !getState().name().equals(terminal.state())) {
            throw new IllegalStateException("Terminal event does not belong to the accepted query");
        }
        writer.terminal().accept(terminal);
        journalTerminalPublished = true;
    }

    private volatile Runnable rejectedWriteCleanup;

    /** One rejected output, owned by the original live statement. Never run on cancellation or an unknown write. */
    public synchronized void bindRejectedWriteCleanup(ExecutionAnchor original, Runnable cleanup) {
        if (journalPublisher == null || journalGrant != original || !hasJournalOwnership()
                || rejectedWriteCleanup != null || isTerminal()) {
            throw new IllegalStateException("Rejected write requires one live accepted query");
        }
        rejectedWriteCleanup = java.util.Objects.requireNonNull(cleanup);
    }

    /** Called only by the serialized cleanup owner after all task and connector callbacks have exited. */
    void retireRejectedWrite() {
        var selected = rejectedWriteCleanup;
        if (selected == null) return;
        if (getState() == QueryState.FAILED && journalTerminalPublished && terminalEffectsApplied()) {
            selected.run();
        }
        rejectedWriteCleanup = null;
    }

    private volatile boolean journalTerminalPublished;

    /** Resident projection of accepted receipts. A frozen terminal awaiting its first receipt is not published. */
    public java.util.Optional<QueryStateEvent> publishedJournalEvent() {
        if (!hasJournalOwnership() || journalPublisher == null) return java.util.Optional.empty();
        return java.util.Optional.of(journalTerminalPublished ? terminalJournalFact : admissionJournalFact);
    }

    /** Only the terminal cleanup owner may record a joined execution while publication is pending. */
    void recordJournalExit() {
        var writer = journalPublisher;
        if (writer == null || writer.grant() != journalGrant || !isTerminal() || !hasJournalOwnership()) {
            throw new IllegalStateException("Physical exit requires the original accepted execution");
        }
        writer.exit().accept(writer.grant());
    }

    private volatile QueryStateEvent admissionJournalFact;
    private volatile QueryStateEvent terminalJournalFact;
    private final CompletableFuture<Boolean> ownershipReady;
    private final boolean locallySubmitted;
    /** A reserved terminal transition; waiters join only after leaving this monitor. */
    @org.pangrova.common.concurrency.GuardedBy("this")
    private CompletableFuture<Void> terminalTransitionPending;
    @org.pangrova.common.concurrency.GuardedBy("this")
    private QueryState pendingTransitionTarget;
    @org.pangrova.common.concurrency.GuardedBy("this")
    private QueryConnectorAuthority connectorAuthority;

    /** Binds exactly once to this query's real issued scope, never to a later query-ID lookup. */
    public synchronized org.pangrova.connector.api.metadata.ConnectorMetadataScope bindConnectorAuthority(
            org.pangrova.connector.api.query.ConnectorQueryAuthority issued) {
        java.util.Objects.requireNonNull(issued, "issued");
        if (connectorAdmissionClosed() || issued.isClosed()) {
            throw new IllegalStateException("Connector query admission is closed: " + issued.queryId());
        }
        if (connectorAuthority == null) connectorAuthority = new QueryConnectorAuthority(this, issued);
        if (!connectorAuthority.matches(issued)) {
            throw new IllegalStateException("Query issued connector authority changed");
        }
        return connectorAuthority;
    }

    synchronized boolean connectorAdmissionClosed() {
        return isTerminal() || pendingTransitionTarget != null
                && TRANSITIONS.get(pendingTransitionTarget).isEmpty();
    }

    /** Returns the exact connector lifetime bound during engine query creation. */
    public synchronized org.pangrova.connector.api.metadata.ConnectorMetadataScope connectorAuthority() {
        if (connectorAuthority == null) {
            throw new IllegalStateException("Query has no issued connector authority");
        }
        return connectorAuthority;
    }

    /** Trusted original-input dispatch only; never a client session property or a new query authority. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void bindOriginalInputDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        if (connectorAuthority == null || !hasJournalOwnership() || connectorAdmissionClosed()
                || !connectorAuthority.queryId().equals(scope.executionId())) {
            throw new IllegalStateException("Original input definition requires its admitted current query owner");
        }
        connectorAuthority.bindOriginalInputDefinition(scope);
    }

    /** Final bound physical plan retained for one protected source on this live admission. */
    @org.pangrova.common.api.annotation.Internal
    public interface SelectedReadPlan {
        /** The immutable selection authorized by compilation. */
        org.pangrova.connector.api.metadata.SelectedTableRead selection();
    }

    /** Only distinct producer stages in one frozen exchange graph may extend their source roster. */
    @org.pangrova.common.api.annotation.Internal
    public interface ExchangeReadPlan extends SelectedReadPlan {
        ExchangeReadPlan include(ExchangeReadPlan producer);
    }

    private SelectedReadPlan selectedReadPlan;

    /** A Dataset-owned Flight task has no SQL scan split. Do not synthesize a SelectedTableRead. */
    @org.pangrova.common.api.annotation.Internal
    public interface DatasetFlightPlan {
        String execution();
        String tenant();
        String principal();
    }

    private DatasetFlightPlan datasetFlightPlan;

    public synchronized void bindDatasetFlight(org.pangrova.connector.api.query.ConnectorQueryAuthority owner, DatasetFlightPlan plan) {
        if (connectorAuthority==null || owner!=connectorAuthority || selectedReadPlan!=null || emptyMaterializationPlan!=null
                || datasetFlightPlan!=null || connectorAdmissionClosed() || !hasJournalOwnership() || journalGrant==null
                || !owner.queryId().equals(plan.execution()) || !plan.execution().equals(journalGrant.executionId())
                || !isOwnedBy(plan.principal()) || !getTenantId().equals(plan.tenant()))
            throw new SecurityException("Dataset Flight plan requires its original Dataset query");
        datasetFlightPlan=plan;
    }

    public synchronized DatasetFlightPlan requireDatasetFlight() {
        if(datasetFlightPlan==null || connectorAdmissionClosed() || !hasJournalOwnership() || journalGrant==null
                || !datasetFlightPlan.execution().equals(journalGrant.executionId()) || !connectorAuthority.queryId().equals(journalGrant.executionId()))
            throw new SecurityException("Dataset Flight owner is no longer live");
        return datasetFlightPlan;
    }


    /** Separate proof type: zero-member private DML has no positive source snapshot. */
    public interface EmptyMaterializationPlan {
        org.pangrova.connector.api.metadata.EmptySelectedRead selection();
    }
    private EmptyMaterializationPlan emptyMaterializationPlan;

    public synchronized void bindEmptyMaterializationPlan(
            org.pangrova.connector.api.query.ConnectorQueryAuthority owner,EmptyMaterializationPlan plan) {
        if (connectorAuthority==null || connectorAuthority!=owner || datasetFlightPlan!=null || selectedReadPlan!=null
                || emptyMaterializationPlan!=null || !isOwnedBy(plan.selection().principal())
                || !plan.selection().tenant().equals(getTenantId()) || connectorAdmissionClosed()
                || journalGrant==null || !hasJournalOwnership()
                || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Empty materialization requires its original live query owner");
        }
        emptyMaterializationPlan=plan;
    }

    public synchronized EmptyMaterializationPlan requireEmptyMaterializationPlan() {
        if (emptyMaterializationPlan==null || connectorAdmissionClosed() || !hasJournalOwnership()
                || journalGrant==null || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Missing original empty materialization plan");
        }
        return emptyMaterializationPlan;
    }

    /** Bind each protected producer once under its original admission, before task approval. */
    public synchronized void bindSelectedReadPlan(
            org.pangrova.connector.api.query.ConnectorQueryAuthority owner, SelectedReadPlan plan) {
        if (connectorAuthority == null || connectorAuthority != owner || datasetFlightPlan!=null || emptyMaterializationPlan!=null
                || !isOwnedBy(plan.selection().principal()) || !plan.selection().tenant().equals(getTenantId())
                || connectorAdmissionClosed() || journalGrant == null || !hasJournalOwnership()
                || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Selected read requires the original live query owner");
        }
        if (selectedReadPlan == null) {
            selectedReadPlan = plan;
        } else if (selectedReadPlan instanceof ExchangeReadPlan exchange && plan instanceof ExchangeReadPlan producer) {
            selectedReadPlan = exchange.include(producer);
        } else {
            throw new SecurityException("Selected read is already bound");
        }
    }

    /** Reacquire the plan only while its original grant is retained by this query. */
    public synchronized SelectedReadPlan requireSelectedReadPlan() {
        if (selectedReadPlan == null || connectorAdmissionClosed() || !hasJournalOwnership()
                || journalGrant == null || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Selected read owner is not live");
        }
        return selectedReadPlan;
    }

    /** Freezes the authorized compilation's external read bindings on its original live query. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void bindProtectedExternalReads(java.util.Map<
            org.pangrova.connector.api.metadata.table.QualifiedTableName,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection> reads) {
        if (connectorAuthority == null || journalGrant == null || !hasJournalOwnership()
                || connectorAdmissionClosed() || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Protected external reads require the original durable query owner");
        }
        connectorAuthority.bindProtectedExternalReads(journalGrant, reads);
    }

    /**
     * Resolves the typed protected table for a verified original issued task. The caller must supply fields
     * from the same tracker-owned task already checked against the durable admission seal, not request fields.
     */
    public synchronized org.pangrova.connector.api.metadata.table.QualifiedTableName requireIssuedExternalTable(
            ExecutionAnchor current, String tenant, String principal,
            String catalog, String source, long snapshot, String registrationSha256) {
        if (connectorAuthority == null || connectorAdmissionClosed()) {
            throw new SecurityException("Missing original policy-protected external Iceberg selection");
        }
        return connectorAuthority.requireIssuedExternalTable(java.util.Objects.requireNonNull(current),
                tenant, principal, catalog, source, snapshot, registrationSha256);
    }

    public synchronized boolean hasConnectorAuthority() {
        return connectorAuthority != null;
    }

    synchronized org.pangrova.connector.api.query.ConnectorQueryOperation enterConnectorOperation(
            org.pangrova.connector.api.query.ConnectorQueryAuthority issued) {
        if (connectorAdmissionClosed()) {
            throw new IllegalStateException("Connector query admission is closed: " + issued.queryId());
        }
        // Lock order is query state, then issued scope. Neither boundary performs I/O.
        return issued.enterOperation();
    }

    /** Creates a state machine whose ownership has already been established externally. */
    public QueryStateMachine() {
        this(false);
    }

    /** Creates an explicitly pending admission, or an externally established execution owner. */
    public QueryStateMachine(boolean ownershipPending) {
        this(ownershipPending, "anonymous");
    }

    /** Captures audit attribution before publication; it never creates authenticated identity. */
    public QueryStateMachine(boolean ownershipPending, String auditPrincipal) {
        locallySubmitted = ownershipPending;
        this.auditPrincipal = auditPrincipal;
        ownershipReady = ownershipPending
                ? new CompletableFuture<>() : CompletableFuture.completedFuture(true);
    }

    /** Submission owner resolves its admission outcome once; later completions cannot overwrite it. */
    public void resolveOwnership(boolean acquired) {
        ownershipReady.complete(acquired);
    }

    /** Waits outside the state monitor for submission admission, not for physical task drain. */
    public boolean awaitOwnership() {
        return ownershipReady.join();
    }

    /** Whether a local rejected submission can be removed without discarding journal responsibility. */
    public boolean discardUnadmittedQuery() { return locallySubmitted && !hasJournalOwnership(); }

    /** Binds the submitted SQL text before publication so terminal audit records are self-describing. */
    public void bindSql(String submittedSql) {
        this.sql = submittedSql;
    }

    /** Submitted SQL text, or null when the query was rejected before parsing. */
    public String getSql() {
        return sql;
    }

    /** Freezes the same audit record for local observation and durable persistence. */
    public QueryAuditRecord freezeTerminalAudit(String queryId) {
        return freezeTerminalAudit(queryId, null);
    }

    /** Capture measured attempt totals once, before any journal publication or observer can release them. */
    public QueryAuditRecord freezeTerminalAudit(String queryId, OperatorStatsSource stats) {
        var existing = terminalAudit;
        if (existing != null) {
            if (!existing.queryId().equals(queryId)) throw new IllegalArgumentException("Foreign query audit");
            return existing;
        }
        var attempts = stats == null ? java.util.List.<OperatorStatsSource.Attempt>of() : stats.attemptStats(queryId);
        Long cpuTimeMs = null;
        Long spilledBytes = null;
        for (var attempt : attempts) {
            // Storage and delivery events can arrive before Velox creates any operators.
            if (attempt.cpuTimeMs() != null) {
                cpuTimeMs = cpuTimeMs == null ? attempt.cpuTimeMs() : Math.addExact(cpuTimeMs, attempt.cpuTimeMs());
            }
            for (var operator : attempt.operators()) {
                spilledBytes = spilledBytes == null ? operator.spillBytes()
                        : Math.addExact(spilledBytes, operator.spillBytes());
            }
        }
        return retainTerminalAudit(queryId, attempts.size(), cpuTimeMs, spilledBytes);
    }

    private synchronized QueryAuditRecord retainTerminalAudit(String queryId, int attempts, Long cpu, Long spilled) {
        if (!isTerminal()) {
            throw new IllegalStateException("Query audit requires a terminal state");
        }
        if (terminalAudit == null) {
            Instant completedAt = Instant.now();
            var committed = committedWrite();
            // The stage registry is the Coordinator's own count, and a connector commit is the only place
            // an output row count is proven; every other quantity waits for retained Native attempt telemetry.
            var record = QueryAuditRecord.terminal(queryId, auditPrincipal, sql, tenantId,
                    stageStates.size(), committed == null ? null : committed.rowsWritten(),
                    java.time.Duration.between(createdAt, completedAt).toMillis(), completedAt,
                    status.state() == QueryState.FINISHED);
            terminalAudit = attempts == 0 ? record : record.withNativeTelemetry(attempts, cpu, spilled);
        }
        if (!terminalAudit.queryId().equals(queryId)) throw new IllegalArgumentException("Foreign query audit");
        return terminalAudit;
    }

    /** The retained terminal audit record, if its query has published it. */
    public Optional<QueryAuditRecord> terminalAudit() {
        return Optional.ofNullable(terminalAudit);
    }

    /** Stage state aggregation: stageId → current StageState. */
    private final ConcurrentHashMap<String, StageState> stageStates =
            new ConcurrentHashMap<>();

    /**
     * Callback for query state transitions.
     * Implementations must be thread-safe and non-blocking.
     */
    @FunctionalInterface
    public interface QueryStateChangeListener {
        void onStateChange(QueryState oldState, QueryState newState);
    }

    /** Registers a listener notified on every successful state transition. */
    public void addStateChangeListener(QueryStateChangeListener listener) {
        listeners.add(listener);
    }

    /** Attempts an atomic transition to the target state; returns false when not allowed. */
    public boolean tryTransition(QueryState target) {
        return tryTransition(target, null);
    }

    /** Publishes the winning failure's error with its terminal state. */
    public boolean tryTransitionToFailed(QueryFailure failureError) {
        return tryTransition(QueryState.FAILED, failureError);
    }

    private boolean tryTransition(QueryState target, QueryFailure failureError) {
        if (!TRANSITIONS.getOrDefault(status.state(), Set.of()).contains(target)) return false;
        boolean terminal = TRANSITIONS.getOrDefault(target, Set.of()).isEmpty();
        boolean executionOwned = !terminal || awaitOwnership();
        if (!executionOwned && target != QueryState.FAILED) return false;
        org.pangrova.query.api.lifecycle.QueryOperation operation;
        try {
            operation = transitionOperations == null ? null : transitionOperations.get();
        } catch (IllegalStateException closedAdmission) {
            if (!TRANSITIONS.getOrDefault(status.state(), Set.of()).contains(target)) return false;
            throw closedAdmission;
        }
        try {
            while (true) {
                Transition decision = reserveTransition(target);
                if (decision == null) return false;
                if (decision.previous() == null) {
                    decision.pending().join();
                    continue;
                }
                publishTransition(decision, target, failureError, executionOwned);
                completeResultEndpointReadiness();
                notifyListeners(decision.previous(), target);
                return true;
            }
        } finally {
            if (operation != null) operation.close();
        }
    }

    private synchronized Transition reserveTransition(QueryState target) {
        if (terminalTransitionPending != null) return new Transition(null, terminalTransitionPending);
        QueryState previous = status.state();
        if (!TRANSITIONS.getOrDefault(previous, Set.of()).contains(target)) return null;
        var pending = new CompletableFuture<Void>();
        Transition decision = new Transition(previous, pending);
        terminalTransitionPending = pending;
        pendingTransitionTarget = target;
        return decision;
    }

    private void publishTransition(Transition decision, QueryState target, QueryFailure failureError,
            boolean executionOwned) {
        try {
            if (executionOwned && TRANSITIONS.getOrDefault(target, Set.of()).isEmpty()) {
                beforeTerminalTransition.run();
            }
        } catch (RuntimeException | Error failure) {
            synchronized (this) {
                terminalTransitionPending = null;
                pendingTransitionTarget = null;
            }
            decision.pending().complete(null);
            throw failure;
        }
        StatusChange change;
        synchronized (this) {
            Status previous = status;
            QueryFailure failure = previous.error();
            if (target == QueryState.FAILED && failure == null) failure = failureError;
            change = publishStatus(target, failure, previous.disposition(),
                    previous.endpoint(), previous.drained());
            if (previous.state() == QueryState.QUEUED && tenantUsageRegistry != null && tenantId != null) {
                tenantUsageRegistry.updateTenantUsage(tenantId, 0, -1);
            }
            terminalTransitionPending = null;
            pendingTransitionTarget = null;
        }
        decision.pending().complete(null);
        change.notifyWaiters();
        if (TRANSITIONS.getOrDefault(target, Set.of()).isEmpty()) {
            terminalStateReady.complete(target);
            nativeWriteCompletionReady.complete(target);
        }
    }

    private record Transition(QueryState previous, CompletableFuture<Void> pending) { }

    /** Execution owner installs the permit supplier before publication; each transition closes its permit. */
    public void setTransitionOperations(java.util.function.Supplier<QueryOperation> operations) {
        transitionOperations = java.util.Objects.requireNonNull(operations);
    }

    /** Retains only the immutable admission and terminal facts for exact journal retries. */
    public QueryStateEvent journalEvent(QueryState target, java.util.function.Supplier<QueryStateEvent> create) {
        boolean admission = target == QueryState.QUEUED;
        if (!admission && !TRANSITIONS.getOrDefault(target, Set.of()).isEmpty()) {
            throw new IllegalArgumentException("Query progress belongs to the live projection");
        }
        var existing = admission ? admissionJournalFact : terminalJournalFact;
        if (existing != null) return existing;
        var candidate = create.get();
        synchronized (this) {
            if (admission) {
                if (admissionJournalFact == null) admissionJournalFact = candidate;
                return admissionJournalFact;
            }
            if (terminalJournalFact == null) terminalJournalFact = candidate;
            return terminalJournalFact;
        }
    }

    /** Persists terminal cleanup responsibility before a terminal state becomes visible. */
    public synchronized void setBeforeTerminalTransition(Runnable recorder) {
        beforeTerminalTransition = java.util.Objects.requireNonNull(recorder, "recorder");
    }

    private volatile java.util.function.BooleanSupplier joinedResultCleanup;
    private volatile java.util.function.Consumer<QueryStateEvent> joinedTerminal;
    private String joinedCommitment;

    /** The successor may finish this accepted read but cannot reserve fresh statement work. */
    public synchronized void bindJoinedTerminal(String commitment, java.util.function.Consumer<QueryStateEvent> terminal) {
        if (joinedResultCleanup == null || joinedTerminal != null || journalPublisher != null
                || status.state() != QueryState.QUEUED || hasJournalOwnership()) {
            throw new IllegalStateException("Expected an unissued joined result");
        }
        org.pangrova.common.crypto.Sha256Digests.requireSha256(commitment, "original acceptance");
        joinedCommitment = commitment;
        joinedTerminal = java.util.Objects.requireNonNull(terminal);
    }

    /** A pending successor can sign only the retained exchange consumer, before its issuance commits. */
    public synchronized void bindJoinedReadPlan(SelectedReadPlan plan) {
        if (!hasJoinedTerminal() || hasJournalOwnership() || status.state() != QueryState.SCHEDULING
                || selectedReadPlan != null || connectorAuthority == null || connectorAdmissionClosed()
                || connectorAuthority.isClosed() || !connectorAuthority.queryId().equals(journalGrant.executionId())
                || !isOwnedBy(plan.selection().principal()) || !plan.selection().tenant().equals(getTenantId())) {
            throw new SecurityException("Recovered read owner or input changed");
        }
        selectedReadPlan = plan;
    }

    public synchronized SelectedReadPlan joinedReadPlan() {
        if (!hasJoinedTerminal() || selectedReadPlan == null || connectorAdmissionClosed()
                || connectorAuthority.isClosed() || !connectorAuthority.queryId().equals(journalGrant.executionId())) {
            throw new SecurityException("Recovered read is no longer live");
        }
        return selectedReadPlan;
    }

    public synchronized String joinedAcceptanceSha256() {
        joinedReadPlan();
        return joinedCommitment;
    }

    public boolean hasJoinedTerminal() {
        return joinedTerminal != null;
    }

    public void publishJoinedTerminal(QueryStateEvent event) {
        var sink = joinedTerminal;
        if (sink == null || journalGrant == null || !hasJournalOwnership() || journalPublisher != null
                || !isTerminal() || !getState().name().equals(event.state()) || terminalJournalFact != event
                || !journalGrant.executionId().equals(event.queryId())) {
            throw new IllegalStateException("Terminal event does not belong to the recovered result");
        }
        sink.accept(event);
    }


    /** A recovered read's original journal owns remote cleanup; the fresh-owner seal cannot be reused. */
    public synchronized void bindJoinedResultCleanup(java.util.function.BooleanSupplier cleanup) {
        if (status.state() != QueryState.QUEUED || journalGrant == null || joinedResultCleanup != null) {
            throw new IllegalStateException("Joined result cleanup requires its one original recovery claim");
        }
        joinedResultCleanup = java.util.Objects.requireNonNull(cleanup);
        beforeTerminalTransition = () -> { };
    }

    java.util.Optional<java.util.function.BooleanSupplier> joinedResultCleanup() {
        return java.util.Optional.ofNullable(joinedResultCleanup);
    }

    public QueryState getState() {
        return status.state();
    }

    public boolean isTerminal() {
        return TRANSITIONS.getOrDefault(status.state(), Set.of()).isEmpty();
    }

    /** Completes when the logical query, including its write commit, reaches a terminal state. */
    public CompletableFuture<QueryState> terminalStateReady() {
        return terminalStateReady.copy();
    }

    /** Holds query termination while a Native write is followed by control-plane publication. */
    public synchronized void deferTerminalUntilControlPlaneResult() {
        if (controlPlaneWriteFinalization || isTerminal()) {
            throw new IllegalStateException(
                    "Control-plane write finalization cannot be installed twice or after termination");
        }
        controlPlaneWriteFinalization = true;
    }

    /** Completes Native-write waiters without exposing FINISHED before publication. */
    public boolean signalNativeWriteCompletedForControlPlane() {
        if (!controlPlaneWriteFinalization) {
            return false;
        }
        QueryState current = getState();
        nativeWriteCompletionReady.complete(current == QueryState.FAILED || current == QueryState.CANCELLED
                ? current : QueryState.FINISHED);
        return true;
    }

    /** Waits for Native commit for a held control-plane write, or ordinary query termination. */
    public CompletableFuture<QueryState> nativeWriteCompletionReady() {
        return controlPlaneWriteFinalization ? nativeWriteCompletionReady.copy() : terminalStateReady();
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    /** Returns the tenant identifier associated with this query, or null if unset. */
    public synchronized String getTenantId() {
        return tenantId;
    }

    /** Returns the submitting principal captured before this query becomes externally visible. */
    public String getAuditPrincipal() {
        return auditPrincipal;
    }

    /** Compares the exact submitting principal with an authenticated caller. */
    public boolean isOwnedBy(String principal) {
        return principal != null && !principal.isBlank() && principal.equals(auditPrincipal);
    }

    /** Assigns the tenant before registering the query for local quota accounting. */
    public synchronized void setTenantId(String tenantId) {
        if (tenantUsageRegistry != null && !java.util.Objects.equals(this.tenantId, tenantId)) {
            throw new IllegalStateException("Tenant cannot change after query registration");
        }
        this.tenantId = tenantId;
    }

    /** Returns elapsed time since query creation in milliseconds. */
    public long getDurationMs() {
        return java.time.Duration.between(createdAt, Instant.now()).toMillis();
    }

    public Optional<QueryFailure> getError() {
        return Optional.ofNullable(status.error());
    }

    /**
     * Records the first error detail when multiple failure paths race.
     */
    public void setError(QueryFailure errorDetail) {
        if (errorDetail == null) return;
        StatusChange change;
        synchronized (this) {
            Status previous = status;
            if (previous.error() != null) return;
            change = publishStatus(previous.state(), errorDetail, previous.disposition(),
                    previous.endpoint(), previous.drained());
        }
        change.notifyWaiters();
    }

    public Optional<ResultEndpoint> getResultEndpoint() {
        return Optional.ofNullable(status.endpoint());
    }

    /** Publishes changed result authority in the same status version as the current query state. */
    public void setResultEndpoint(ResultEndpoint resultEndpoint) {
        java.util.Objects.requireNonNull(resultEndpoint, "resultEndpoint must not be null");
        StatusChange change;
        synchronized (this) {
            Status previous = status;
            if (resultEndpoint.equals(previous.endpoint())) return;
            if (previous.disposition() == ResultDisposition.NONE) {
                throw new IllegalStateException("A resultless query cannot publish a result endpoint");
            }
            change = publishStatus(previous.state(), previous.error(), ResultDisposition.STREAM,
                    resultEndpoint, previous.drained());
        }
        completeResultEndpointReadiness();
        change.notifyWaiters();
    }

    /** Publishes that this query intentionally has no client result stream. */
    public void markNoResult() {
        StatusChange change;
        synchronized (this) {
            Status previous = status;
            if (previous.disposition() == ResultDisposition.NONE) {
                return;
            }
            if (previous.disposition() == ResultDisposition.STREAM) {
                throw new IllegalStateException("A streaming query cannot discard its result endpoint");
            }
            change = publishStatus(previous.state(), previous.error(), ResultDisposition.NONE,
                    null, previous.drained());
        }
        change.notifyWaiters();
    }

    private void completeResultEndpointReadiness() {
        Status snapshot = status;
        QueryState current = snapshot.state();
        if (snapshot.disposition() == ResultDisposition.STREAM
                && (current == QueryState.RUNNING
                || current == QueryState.FINISHING || current == QueryState.FINISHED)) {
            resultEndpointReady.complete(snapshot.endpoint());
        }
    }

    /** Coherent state, result disposition, authority and physical-release evidence for one query owner. */
    public record Status(long version, QueryState state, QueryFailure error,
                         ResultDisposition disposition, ResultEndpoint endpoint, boolean drained,
                         BranchSelection branchSelection,
                         org.pangrova.connector.api.write.CommittedWrite committedWrite) {
        public Status {
            if (disposition == null || disposition == ResultDisposition.UNAVAILABLE) {
                throw new IllegalArgumentException("Live status requires a live result disposition");
            }
            disposition.validateEndpoint(endpoint);
            if (disposition == ResultDisposition.PENDING && TRANSITIONS.get(state).isEmpty()) {
                throw new IllegalArgumentException("PENDING must not survive terminal completion");
            }
        }

        /** Checks whether this owner projection can satisfy the client's requested continuation. */
        public boolean reaches(QueryWaitTarget target, long observedVersion) {
            boolean terminal = TRANSITIONS.get(state).isEmpty();
            return switch (target) {
                case NEXT_VERSION -> version != observedVersion;
                case RESULT_OR_TERMINAL -> terminal
                        || (disposition == ResultDisposition.STREAM
                            && (state == QueryState.RUNNING || state == QueryState.FINISHING));
                case TERMINAL -> terminal;
                case DRAINED -> drained;
            };
        }
    }

    public Status status() {
        return status;
    }

    /** Admits a detachable observer in the same section that compares its version. */
    public synchronized CompletableFuture<Status> awaitStatus(QueryWaitTarget target, long observedVersion) {
        Status current = status;
        if (current.reaches(target, observedVersion)) return CompletableFuture.completedFuture(current);
        var observer = new CompletableFuture<Status>();
        if (statusWaiters == null) {
            statusWaiters = new EnumMap<>(QueryWaitTarget.class);
        }
        statusWaiters.computeIfAbsent(target, ignored -> new HashSet<>()).add(observer);
        observer.whenComplete((result, failure) -> removeStatusWaiter(target, observer));
        return observer;
    }

    private synchronized void removeStatusWaiter(QueryWaitTarget target, CompletableFuture<Status> observer) {
        if (statusWaiters == null) return;
        var waiting = statusWaiters.get(target);
        if (waiting != null && waiting.remove(observer) && waiting.isEmpty()) statusWaiters.remove(target);
        if (statusWaiters.isEmpty()) statusWaiters = null;
    }

    private StatusChange publishStatus(QueryState state, QueryFailure error,
            ResultDisposition disposition, ResultEndpoint endpoint, boolean drained) {
        long previousVersion = status.version();
        ResultDisposition publishedDisposition =
                TRANSITIONS.get(state).isEmpty() && disposition == ResultDisposition.PENDING
                        ? ResultDisposition.NONE
                        : disposition;
        boolean terminal = TRANSITIONS.get(state).isEmpty();
        if (state == QueryState.RUNNING && executionStartedAt == null) {
            // Reaching RUNNING is the only boundary this owner can prove for the time a query waited before it
            // executed; a query that never ran has no queued interval to report.
            executionStartedAt = Instant.now();
        }
        var next = new Status(Math.incrementExact(previousVersion), state, error, publishedDisposition, endpoint,
                drained, state == QueryState.FINISHED ? branchSelection : null,
                terminal ? committedWrite : null);
        status = next;
        if (statusWaiters == null) return StatusChange.UNOBSERVED;
        List<Set<CompletableFuture<Status>>> released = null;
        var waiting = statusWaiters.entrySet().iterator();
        while (waiting.hasNext()) {
            var entry = waiting.next();
            if (next.reaches(entry.getKey(), previousVersion)) {
                if (released == null) released = new ArrayList<>(statusWaiters.size());
                released.add(entry.getValue());
                waiting.remove();
            }
        }
        if (statusWaiters.isEmpty()) statusWaiters = null;
        return released == null ? StatusChange.UNOBSERVED : new StatusChange(released, next);
    }

    private record StatusChange(List<Set<CompletableFuture<Status>>> waiters, Status status) {
        private static final StatusChange UNOBSERVED = new StatusChange(List.of(), null);

        void notifyWaiters() {
            for (var group : waiters) {
                for (var observer : group) observer.complete(status);
            }
        }
    }

    /** Observer-owned wait; completing or cancelling it cannot alter the owner's readiness. */
    public CompletableFuture<ResultEndpoint> resultEndpointReady() {
        return resultEndpointReady.copy();
    }

    /** Signals that a resultless write has reached its actual Worker dispatch. */
    public void markWriteDispatchReady() {
        QueryState current = status.state();
        if (current == QueryState.RUNNING || current == QueryState.FINISHING || current == QueryState.FINISHED) {
            writeDispatchReady.complete(null);
        }
    }

    /** Observer-owned wait for actual Worker dispatch, independent of other observers' cancellation. */
    public CompletableFuture<Void> writeDispatchReady() {
        return writeDispatchReady.copy();
    }

    /** True only after the execution owner signals a dispatched write in an executable state. */
    public boolean isWriteDispatchReady() {
        return writeDispatchReady.isDone();
    }

    /** Records the scheduler's read-only execution before the first task can report. */
    public void markReadOnlyTaskExecution() {
        readOnlyTaskExecution = true;
    }

    @GuardedBy("this")
    private boolean streamResultRequired;
    @GuardedBy("this")
    private boolean streamCompletionDeferred;

    /** A locally issued streaming read cannot finish resultless while its real endpoint is pending. */
    public synchronized void requireStreamResultBeforeFinish() {
        if (!readOnlyTaskExecution || status.state() != QueryState.SCHEDULING
                || status.disposition() != ResultDisposition.PENDING || streamResultRequired) {
            throw new IllegalStateException("A required stream must be armed once before read dispatch");
        }
        streamResultRequired = true;
    }

    /** Keeps successful Native completion under the original owner until its pending endpoint is published. */
    public synchronized boolean deferStreamCompletion() {
        if (!streamResultRequired || status.disposition() != ResultDisposition.PENDING) return false;
        streamCompletionDeferred = true;
        return true;
    }

    /** The existing dispatch owner consumes deferred completion only after publishing the actual result. */
    public synchronized boolean takeDeferredStreamCompletion() {
        if (!streamCompletionDeferred || status.disposition() != ResultDisposition.STREAM
                || status.state() == QueryState.FAILED || status.state() == QueryState.CANCELLED) return false;
        streamCompletionDeferred = false;
        return true;
    }

    /** Requires positive local planning evidence. Recovered executions have no such evidence. */
    public boolean hasReadOnlyTaskExecution() {
        return readOnlyTaskExecution;
    }

    /** Acquires a health probe while this submission is still eligible for dispatch. */
    public synchronized void acquireAdmissionHealthProbe(java.util.function.BooleanSupplier acquire) {
        if (isTerminal()) return;
        if (admissionHealthProbe) {
            throw new IllegalStateException("Query already owns an admission health probe");
        }
        admissionHealthProbe = acquire.getAsBoolean();
    }

    /** Transfers this query's health probe to its terminal observer. */
    public synchronized boolean takeAdmissionHealthProbe() {
        boolean acquired = admissionHealthProbe;
        admissionHealthProbe = false;
        return acquired;
    }

    /** Terminal owner claims logical notifications once, after durable terminal recording succeeds. */
    public boolean claimTerminalEffects() {
        return terminalEffectsApplied.compareAndSet(false, true);
    }

    /** Logical publication evidence; does not certify physical resource release. */
    public boolean terminalEffectsApplied() {
        return terminalEffectsApplied.get();
    }

    /**
     * Claims the single running observation of this query.
     *
     * <p>Returns false once a terminal already published its effects, so a claim that loses
     * the race against terminal publication can never leave an unpaired increment behind.</p>
     */
    public synchronized boolean claimRunningObservation(long nanos) {
        if (runningObservationClaimed || terminalEffectsApplied.get()) return false;
        runningObservationClaimed = true;
        runningObservedAtNanos = nanos;
        return true;
    }

    /** Releases the single running observation and returns its start, or empty when nothing is paired. */
    public synchronized OptionalLong releaseRunningObservation() {
        if (!runningObservationClaimed || runningObservationReleased) return OptionalLong.empty();
        runningObservationReleased = true;
        return OptionalLong.of(runningObservedAtNanos);
    }

    // ── Stage state aggregation ──

    /**
     * Updates the tracked state for a Stage.
     * Called by StageStateMachine listeners to maintain the aggregation view.
     */
    public void updateStageState(String stageId, StageState stageState) {
        stageStates.put(stageId, stageState);
    }

    /**
     * Returns the current state of a specific Stage, or empty if not tracked.
     */
    public Optional<StageState> getStageState(String stageId) {
        return Optional.ofNullable(stageStates.get(stageId));
    }

    /**
     * Returns an immutable snapshot of all Stage states.
     */
    public Map<String, StageState> getStageStates() {
        return Map.copyOf(stageStates);
    }

    /**
     * Called when a Stage fails. Transitions the query to FAILED if not already terminal.
     *
     * <p>Sets the error atomically: the error is set BEFORE the CAS transition
     * so that any thread observing state=FAILED will also see the error detail.
     * Uses {@code compareAndSet(null, stageError)} to preserve the first error
     * when multiple stages fail concurrently.</p>
     */
    public void onStageFailed(String stageId, QueryFailure stageError) {
        updateStageState(stageId, StageState.FAILED);
        tryTransitionToFailed(stageError);
    }

    private void notifyListeners(QueryState oldState, QueryState newState) {
        for (QueryStateChangeListener listener : listeners) {
            listener.onStateChange(oldState, newState);
        }
    }

    /**
     * Creates a callback that advances
     * this state machine to FINISHED from any non-terminal state.
     *
     * <p>Walks through the state sequence (PLANNING → SCHEDULING → RUNNING →
     * FINISHING → FINISHED), attempting each transition via {@link #tryTransition}
     * which silently skips states not reachable from the current state. For example,
     * if the state machine is already in RUNNING, the PLANNING/SCHEDULING transitions
     * return false (no-op), and the finisher proceeds from RUNNING → FINISHING → FINISHED.</p>
     *
     * <p>Idempotent: if the state machine is already FINISHED, this is a no-op.
     * This is required because DML dispatch (DELETE/UPDATE/MERGE) may complete the
     * state machine internally via the DAG engine dispatch path, and the caller
     * (StatementDispatcher.toDispatchResult) invokes toFinisher a second time.</p>
     *
     * @throws PangrovaException if the state machine cannot reach FINISHED (e.g., FAILED/CANCELLED)
     */
    public Runnable toFinisher() {
        return () -> {
            if (getState() == QueryState.FINISHED) {
                return;
            }
            // Walk through intermediate states using the TRANSITIONS map.
            // Each tryTransition is a no-op if the current state cannot reach
            // the target, so this safely advances from any non-terminal state.
            for (QueryState step : List.of(QueryState.PLANNING, QueryState.SCHEDULING,
                    QueryState.RUNNING, QueryState.FINISHING, QueryState.FINISHED)) {
                if (getState() == QueryState.FINISHED) {
                    return;
                }
                tryTransition(step);
            }
            QueryState current = getState();
            if (current != QueryState.FINISHED) {
                throw new PangrovaException(PangrovaErrorCode.RUNTIME_TASK_FAILED,
                        "Cannot transition query to FINISHED — current state: " + current);
            }
        };
    }
}
