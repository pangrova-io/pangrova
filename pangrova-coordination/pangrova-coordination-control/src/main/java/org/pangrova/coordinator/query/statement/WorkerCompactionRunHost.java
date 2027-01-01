package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordinator.coordination.LocalExecutionOwnership;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.concurrent.GuardedBy;
import org.pangrova.coordinator.query.statement.enums.Result;

/**
 * Process-owned, bounded lifetime for actual distributed maintenance. SQL and automated
 * maintenance borrow the same host; the format retains its original publication authority.
 * No resource is manufactured from a successful RPC or from an expired lease.
 */
@Internal
@ThreadSafe
public final class WorkerCompactionRunHost implements WorkerCompactionExecution, AutoCloseable {
    private final WorkerCompactionCoordinator coordinator;
    private final WorkerCompactionSuccessor successor;
    private final LocalExecutionOwnership coordination;
    private final DistributedLease leases;
    private final TableControlMaintenanceService history;
    private final String coordinatorId;
    private final Policy policy;
    private final Clock clock;
    private final CountDownLatch shutdown = new CountDownLatch(1);
    // Covers the complete use of shared dependencies, including admission before a Session exists.
    private final ReentrantReadWriteLock visitors = new ReentrantReadWriteLock(true);
    private final Duration leaseTtl;
    private final int maxActiveRuns;
    @GuardedBy("this")
    private boolean installed;
    @GuardedBy("this")
    private final Map<UUID, Session> active = new HashMap<>();
    @GuardedBy("this")
    private final Map<String, Session> activeByExecution = new HashMap<>();

    /** Host is installed only by an explicitly qualified serving deployment. */
    public WorkerCompactionRunHost(WorkerCompactionCoordinator coordinator, Authorities authorities,
            Policy policy, Clock clock,
            Duration leaseTtl, int maxActiveRuns) {
        this.coordinator = Objects.requireNonNull(coordinator);
        this.coordination = Objects.requireNonNull(authorities.coordination());
        this.leases = Objects.requireNonNull(authorities.leases());
        this.history = Objects.requireNonNull(authorities.history());
        this.coordinatorId = Objects.requireNonNull(authorities.coordinatorId());
        this.policy = Objects.requireNonNull(policy);
        this.clock = Objects.requireNonNull(clock);
        this.leaseTtl = Objects.requireNonNull(leaseTtl);
        if (leaseTtl.isNegative() || leaseTtl.isZero() || maxActiveRuns <= 0) {
            throw new IllegalArgumentException("Distributed compaction requires bounded host ownership");
        }
        this.maxActiveRuns = maxActiveRuns;
        this.successor = new WorkerCompactionSuccessor(authorities, leaseTtl, clock);
    }

    /** Registers the sole report route before this host can acquire a run or dispatch work. */
    synchronized void install() {
        if (isClosed() || installed) throw new IllegalStateException("Compaction host cannot be installed");
        coordinator.installReportRoute(this::signalProgress);
        installed = true;
    }

    private synchronized void requireServing() {
        if (isClosed()) throw new IllegalStateException("Distributed compaction host is closed");
        if (!installed) throw new IllegalStateException("Compaction report route is not installed");
    }

    /** Existing deployment-owned persistence and process authority; no second coordination backend. */
    public record Authorities(LocalExecutionOwnership coordination, DistributedLease leases,
            TableControlMaintenanceService history, String coordinatorId,
            Function<TableMaintenanceRun, PublicationClaim> publication) {
        /** For a host invoked with an existing, caller-owned local claim. */
        public Authorities(LocalExecutionOwnership coordination, DistributedLease leases,
                TableControlMaintenanceService history, String coordinatorId) {
            this(coordination, leases, history, coordinatorId, admission -> new PublicationClaim(
                    coordination.requireExecutionAnchor(admission.runId().toString()), () -> {}));
        }
    }

    /** A fresh publication request must exclude concurrent background yield of this exact grant. */
    public record PublicationClaim(ExecutionAnchor anchor, Runnable release) implements AutoCloseable {
        @Override
        public void close() { release.run(); }
    }

    /** Exact target and connector binding supplied by the existing governed maintenance path. */
    public static final class Target {
        private final TableControlRecord table;
        private final MaintenanceOperation operation;
        private final String mode;
        private final String version;
        private final TableIdentity physical;
        private final Scope scope;
        private final Function<ConnectorMaintenanceRun, Optional<CompactionMaintenance>> connector;
        private final boolean recordedPlannerRequired;
        private final Runnable requireAuthority;

        /** Captures the original immutable deployment and policy together with the governed connector operation. */
        public Target(TableControlRecord table, MaintenanceOperation operation, String mode, String version,
                TableIdentity physical, CatalogExecutionBinding catalog, SecurityContext security,
                Function<ConnectorMaintenanceRun, Optional<CompactionMaintenance>> connector,
                Runnable requireAuthority) {
            this(table, operation, mode, version, physical, catalog, security, connector, false, requireAuthority);
        }

        /** Optional format candidates may not substitute a local connector for the original recorded owner. */
        Target(TableControlRecord table, MaintenanceOperation operation, String mode, String version,
                TableIdentity physical, CatalogExecutionBinding catalog, SecurityContext security,
                Function<ConnectorMaintenanceRun, Optional<CompactionMaintenance>> connector,
                boolean recordedPlannerRequired, Runnable requireAuthority) {
            this.table = Objects.requireNonNull(table);
            this.operation = Objects.requireNonNull(operation);
            this.mode = Objects.requireNonNull(mode);
            this.version = Objects.requireNonNull(version);
            this.physical = Objects.requireNonNull(physical);
            scope = new Scope(Objects.requireNonNull(catalog), Objects.requireNonNull(security));
            this.connector = Objects.requireNonNull(connector);
            this.recordedPlannerRequired = recordedPlannerRequired;
            this.requireAuthority = Objects.requireNonNull(requireAuthority);
            if (!operation.isCompaction() || version.isBlank()) {
                throw new IllegalArgumentException("Worker maintenance requires an exact source version");
            }
        }

        public TableControlRecord table() { return table; }
        public MaintenanceOperation operation() { return operation; }
        public String mode() { return mode; }
        public String version() { return version; }
        public TableIdentity physical() { return physical; }

        /** Qualifies only the original exact deployment and its tenant in the serving policy. */
        public boolean qualifiesCatalog(java.util.function.BiPredicate<CatalogExecutionBinding, String> qualifies) {
            return qualifies.test(scope.catalog(), scope.security().getTenantId());
        }

        CatalogExecutionBinding catalog() { return scope.catalog(); }
        SecurityContext security() { return scope.security(); }
        Function<ConnectorMaintenanceRun, Optional<CompactionMaintenance>> connector() { return connector; }
        Runnable requireAuthority() { return requireAuthority; }

        /** Both are immutable built messages. Keep their complete exact fields together for the original run. */
        private record Scope(CatalogExecutionBinding catalog, SecurityContext security) {}
    }

    /**
     * Deployment owner must qualify the exact catalog, source capability, available Worker
     * resources and physical limits. Empty does not advertise distributed support.
     */
    @FunctionalInterface
    public interface Policy {
        Optional<Limits> qualify(Target target);

        /** Optional explicit private service only after the existing original deployment and run qualify. */
        default Optional<RecordedPlanner> recordedPlanner(Target target) {
            return Optional.empty();
        }

        /** Only a separately qualified format may publish an already settled original inventory. */
        default Optional<SuccessorPublisher> successorPublisher(Target target) {
            return Optional.empty();
        }

    }

    /** Positive bounded scheduling and physical admission limits for one deployment. */
    /** Private factory selected solely by the already qualified host. */
    @FunctionalInterface
    public interface RecordedPlanner {
        WorkerCompactionPlanningLease open(CompactionPlanningRequest request, Runnable requireOwned);
    }

    @FunctionalInterface
    public interface SuccessorPublisher {
        CompactionMaintenance.Publication publish(CompactionPlanningRequest request, ExecutionAnchor claim,
                LeaseEntry lease, Runnable checkpoint);
    }

    public record Limits(CompactionPlan.Budget budget, Duration runTimeout, int pagesPerVisit,
            int workerActionsPerVisit, Duration visitTimeout, Duration pollInterval) {
        public Limits {
            Objects.requireNonNull(budget);
            if (budget.maxOutputBytesPerGroup() == Long.MAX_VALUE
                    || budget.maxWorkingSetBytesPerGroup() == Long.MAX_VALUE
                    || budget.maxInputBytesPerGroup() == Long.MAX_VALUE
                    || pagesPerVisit <= 0 || workerActionsPerVisit <= 0
                    || runTimeout.isZero() || runTimeout.isNegative()
                    || visitTimeout.isZero() || visitTimeout.isNegative()
                    || pollInterval.isZero() || pollInterval.isNegative()
                    || pollInterval.toMillis() < 1) {
                throw new IllegalArgumentException("Distributed compaction limits must be finite and positive");
            }
        }
    }

    /** Durable terminal receipt plus exact publication metrics when acknowledged. */
    public record Outcome(TableMaintenanceRun run, Optional<CompactionMaintenance.Publication> publication,
            Optional<CompactionWorkStatistics> statistics) {
        public Outcome {
            if (run.state() != MaintenanceRunState.SUCCEEDED && run.state() != MaintenanceRunState.SKIPPED) {
                throw new IllegalArgumentException("Worker compaction has no successful terminal outcome");
            }
            publication = Objects.requireNonNull(publication);
            statistics = Objects.requireNonNull(statistics);
        }
    }

    /**
     * Advisory scheduling qualification for this exact source. It does not reserve
     * a run, assign a Worker, or guarantee that the subsequent admission succeeds.
     */
    @Override
    public boolean qualifiesForScheduling(Target target) {
        var visitor = visitors.readLock();
        visitor.lock();
        try {
            synchronized (this) {
                if (isClosed() || !installed) return false;
            }
            target.requireAuthority().run();
            return qualify(target).isPresent();
        } finally {
            visitor.unlock();
        }
    }

    private Optional<Limits> qualify(Target target) {
        var limits = policy.qualify(target);
        return limits.isPresent() && target.recordedPlannerRequired && policy.recordedPlanner(target).isEmpty()
                ? Optional.empty() : limits;
    }

    /**
     * A qualified target uses the actual Worker route; absence before admission preserves the
     * existing governed connector path. An admitted run can never switch to that path.
     */
    @Override
    public Optional<Outcome> execute(Target target) {
        var visitor = visitors.readLock();
        visitor.lock();
        try {
            requireServing();
            return executeWhileOpen(target);
        } finally {
            visitor.unlock();
        }
    }

    private Optional<Outcome> executeWhileOpen(Target target) {
        target.requireAuthority().run();
        var pending = history.findPendingWorkerCompaction(target.table().tableId());
        requirePendingTarget(target, pending);
        var limits = qualify(target);
        // Only the ordinary qualified path can clear an original run that is proven
        // never to have issued physical work. No lease or anchor is acquired here.
        if (limits.isPresent() && pending.isPresent() && !hasActiveSession(target.table().tableId())) {
            var original = pending.orElseThrow();
            WorkerCompactionRunAdmission.reopen(original);
            if (history.recoverUnissuedWorkerCompaction(original).isPresent()) {
                target.requireAuthority().run();
                pending = history.findPendingWorkerCompaction(target.table().tableId());
                requirePendingTarget(target, pending);
            }
        }
        Session session;
        synchronized (this) {
            if (isClosed()) throw new IllegalStateException("Distributed compaction host is closed");
            session = active.get(target.table().tableId());
            if (session == null) {
                if (limits.isEmpty()) {
                    if (pending.isPresent()) {
                        throw new IllegalStateException("Original compaction requires its qualified deployment");
                    }
                    return Optional.empty();
                }
                if (active.size() >= maxActiveRuns) {
                    throw new IllegalStateException("Distributed compaction host capacity is exhausted");
                }
                session = new Session(target, limits.orElseThrow(), pending);
                active.put(target.table().tableId(), session);
                activeByExecution.put(session.runId.toString(), session);
            }
            // Reserve the active session before releasing the host monitor. Retirement cannot
            // leave another visitor holding a stale session, and shutdown cannot miss this owner.
            if (!session.tryEnter()) {
                throw new IllegalStateException("Original Worker compaction already has a live local visitor");
            }
        }
        RuntimeException primary = null;
        try {
            session.requireTarget(target);
            if (limits.isEmpty()) {
                throw new IllegalStateException("Original compaction deployment no longer qualifies");
            }
            var result = session.execute(target);
            remove(session);
            return Optional.of(result);
        } catch (RuntimeException failure) {
            primary = failure;
            // A durable admission may exist even after a lost acknowledgement. Keep the exact
            // original local owner, never create a replacement or mark a different terminal.
            if (session.handedToRecovery || (session.admission != null && session.guard == null)) {
                remove(session);
            } else if (!session.mayHaveAdmission) {
                try {
                    session.abandonUnadmitted();
                    remove(session);
                } catch (RuntimeException cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        } finally {
            finishVisit(session, primary);
        }
    }

    private synchronized boolean hasActiveSession(UUID tableId) {
        return active.containsKey(tableId);
    }

    private static void requirePendingTarget(Target target, Optional<TableMaintenanceRun> pending) {
        if (pending.filter(run -> run.operation() != target.operation()
                || !run.mode().equals(target.mode()) || !run.actor().equals(target.security().getPrincipal())
                || !target.security().getTenantId().equals(run.details().get("maintenance_tenant"))).isPresent()) {
            throw new IllegalStateException("Original Worker compaction belongs to another maintenance request");
        }
    }

    private void finishVisit(Session session, RuntimeException primary) {
        synchronized (this) {
            if ((!isClosed() && !session.expired()) || active.get(session.tableId) != session) {
                // A retired session needs no cleanup; close or expiry can acquire an idle survivor.
                session.lock.unlock();
                return;
            }
        }
        try {
            session.shutdown();
            remove(session);
        } catch (RuntimeException cleanup) {
            if (primary == null) throw cleanup;
            if (cleanup != primary) primary.addSuppressed(cleanup);
        } finally {
            session.lock.unlock();
        }
    }

    private synchronized void remove(Session session) {
        active.remove(session.tableId, session);
        activeByExecution.remove(session.runId.toString(), session);
        session.progress.close();
    }

    // Notifications retain no history or task inventory; a report for a retired run has no waiter.
    private void signalProgress(String executionId) {
        Session session;
        synchronized (this) {
            session = activeByExecution.get(executionId);
        }
        if (session != null) session.progress.signal();
    }

    private final class Session {
        private final UUID tableId;
        private final UUID runId;
        private final Target original;
        private final Limits limits;
        private final ReentrantLock lock = new ReentrantLock();
        private final CompactionRunWakeup progress = new CompactionRunWakeup();
        private volatile Instant deadline;
        private LeaseEntry lease;
        private MaintenanceLeaseGuard guard;
        private ExecutionAnchor anchor;
        private TableMaintenanceRun admission;
        private WorkerCompactionRunExecution execution;
        private WorkerCompactionPlanningLease planningLease;
        private Outcome outcome;
        private Target currentTarget;
        private boolean mayHaveAdmission;
        private boolean handedToRecovery;

        Session(Target target, Limits limits, Optional<TableMaintenanceRun> pending) {
            this.original = target;
            this.limits = limits;
            this.tableId = target.table().tableId();
            this.runId = pending.map(TableMaintenanceRun::runId).orElseGet(UUID::randomUUID);
            this.deadline = pending.map(WorkerCompactionRunAdmission::reopen)
                    .map(WorkerCompactionRunAdmission::deadline)
                    .orElseGet(() -> Instant.ofEpochMilli(clock.instant().plus(limits.runTimeout()).toEpochMilli()));
            this.admission = pending.orElse(null);
            this.mayHaveAdmission = pending.isPresent();
        }

        boolean tryEnter() {
            // Reentrant callbacks must not masquerade as a distinct host visitor.
            return !lock.isHeldByCurrentThread() && lock.tryLock();
        }

        boolean expired() {
            return !deadline.isAfter(clock.instant());
        }

        private void requireActiveDeadline() {
            requireServing();
            if (expired()) {
                throw new IllegalStateException("Original Worker compaction reached its admitted deadline");
            }
        }

        void requireTarget(Target target) {
            if (!tableId.equals(target.table().tableId()) || !original.operation().equals(target.operation())
                    || !original.mode().equals(target.mode()) || !original.physical().equals(target.physical())
                    || original.recordedPlannerRequired != target.recordedPlannerRequired
                    || !original.catalog().equals(target.catalog()) || !original.security().equals(target.security())) {
                throw new IllegalStateException("Original Worker compaction must retain its admitted target and actor");
            }
            target.requireAuthority().run();
        }

        private Optional<Outcome> recoverSettled(Target target) {
            if (admission == null || guard != null) return Optional.empty();
            return successor.publish(target, admission, limits, policy, WorkerCompactionRunHost.this::requireServing);
        }

        Outcome execute(Target target) {
            currentTarget = target;
            if (outcome != null) {
                finishRetirement();
                return outcome;
            }
            // An acknowledgement can be lost just before the admitted deadline. Confirm
            // an already settled sequence first; this performs no new format operation.
            if (admission != null && execution != null && execution.readyToPublish()) {
                var terminal = history.confirmedTerminal(admission);
                if (terminal.isPresent()) {
                    outcome = confirmedOutcome(terminal.orElseThrow());
                    finishRetirement();
                    return outcome;
                }
            }
            requireServing();
            var published = recoverSettled(target);
            if (published.isPresent()) return published.orElseThrow();
            if (expired()) {
                // A timed-out stage is unresolved, not physically drained.
                yieldOwnership();
                throw new IllegalStateException("Original Worker compaction expired and requires recovery");
            }
            installOwnership(target);
            requireServing();
            var context = recorded(target);
            if (admission == null) {
                mayHaveAdmission = true;
                var observed = history.findPendingWorkerCompaction(tableId);
                if (observed.isPresent()) {
                    admission = observed.orElseThrow();
                    if (!runId.equals(admission.runId())) {
                        throw new IllegalStateException("A different original maintenance run is pending");
                    }
                } else {
                    admission = coordinator.admitRecordedRun(context, target.table(), target.operation(), target.mode(),
                            original.version(), target.physical(), limits.budget(), deadline);
                }
            }
            var terminal = history.confirmedTerminal(admission);
            if (terminal.isPresent()) {
                // A generic terminal row alone is not independent release evidence. Local
                // publication retry must still own the exact previously settled sequence.
                if (execution == null || !execution.readyToPublish()) {
                    throw new IllegalStateException("Terminal compaction requires its original settled sequence");
                }
                outcome = confirmedOutcome(terminal.orElseThrow());
            } else {
                outcome = drive(target, context);
            }
            finishRetirement();
            return outcome;
        }

        private void finishRetirement() {
            try {
                retire();
            } catch (RuntimeException failure) {
                throw new org.pangrova.coordinator.exception.MaintenancePostSettlementException(
                        outcome.run(), "Worker execution retirement", failure);
            }
        }

        private void installOwnership(Target target) {
            if (guard != null) {
                guard.requireHeld();
                return;
            }
            String key = "table-maintenance:" + tableId;
            if (admission != null) {
                // Recover only the same actual local grant. Never reacquire an expired lease
                // or allocate a successor token while old physical work may remain owned.
                lease = leases.currentHolder(key).orElseThrow(() ->
                        new IllegalStateException("Original compaction requires successor recovery"));
                anchor = coordination.requireExecutionAnchor(runId.toString());
                WorkerCompactionRunAdmission.reopen(admission).requireOriginal(
                        admission, lease, target.catalog(), anchor, target.security());
            } else {
                lease = leases.tryAcquire(key, coordinatorId + ":" + runId, leaseTtl).orElseThrow(() ->
                        new IllegalStateException("Table maintenance is already in progress"));
                anchor = coordination.acquireQueryOwnership(runId.toString(), coordinatorId,
                        target.security().getTenantId()).orElseThrow(() ->
                                new IllegalStateException("Could not reserve original compaction execution"))
                        .anchor();
                // The recorded planner seals the persisted deadline against this exact grant.
                // A later heartbeat must never extend that original authorization.
                if (target.recordedPlannerRequired && deadline.isAfter(anchor.expiresAt())) {
                    deadline = Instant.ofEpochMilli(anchor.expiresAt().toEpochMilli());
                }
            }
            guard = new MaintenanceLeaseGuard(leases, lease, leaseTtl);
            guard.requireHeld();
        }

        private WorkerCompactionCoordinator.RecordedRun recorded(Target target) {
            return new WorkerCompactionCoordinator.RecordedRun(runId, history, leases, lease, coordination,
                    target.catalog(), target.table().schema(), target.table().table(), target.security(),
                    () -> {
                        requireActiveDeadline();
                        guard.requireHeld();
                        // This is also the visit and publication fence. Resolve the current caller
                        // here so that a resumed run neither retains an old caller nor probes twice.
                        currentTarget.requireAuthority().run();
                        requireActiveDeadline();
                    });
        }

        private CompactionMaintenance originalConnector(Target target,
                WorkerCompactionCoordinator.RecordedRun context) {
            var originalAdmission = WorkerCompactionRunAdmission.reopen(admission);
            var source = originalAdmission.requireOriginal(
                    admission, lease, target.catalog(), anchor, target.security());
            if (planningLease == null) {
                var selected = policy.recordedPlanner(target);
                if (selected.isPresent()) {
                    var checkpoint = WorkerCompactionCoordinator.originalCheckpoint(context, admission,
                            originalAdmission, anchor);
                    checkpoint.run();
                    var key = new SourceTableKey(target.security().getTenantId(),
                            new SchemaTableName(target.table().schema(), target.table().table()));
                    var request = new CompactionPlanningRequest(source, key, target.physical(),
                            originalAdmission.budget(), target.catalog(), target.security(),
                            originalAdmission.deadline().toEpochMilli());
                    planningLease = Objects.requireNonNull(selected.orElseThrow().open(request, checkpoint));
                } else if (target.recordedPlannerRequired) {
                    throw new IllegalStateException("Original recorded compaction planner is unavailable");
                }
            }
            return planningLease == null ? target.connector().apply(source).orElseThrow(() ->
                    new IllegalStateException("Original compaction connector is unavailable")) : planningLease;
        }

        private Outcome drive(Target target, WorkerCompactionCoordinator.RecordedRun context) {
            try {
                if (execution == null) {
                    var connector = originalConnector(target, context);
                    var stageReads = Optional.ofNullable(planningLease)
                            .flatMap(WorkerCompactionPlanningLease::stageReads);
                    execution = coordinator.openRecordedExecution(context, connector, target.physical(),
                            limits.workerActionsPerVisit(), stageReads);
                }
                while (!execution.readyToPublish()) {
                    if (isClosed() || expired()) {
                        throw new IllegalStateException("Original Worker compaction reached its admitted deadline");
                    }
                    var visited = execution.visit(limits.pagesPerVisit(), limits.visitTimeout());
                    if (execution.shouldWaitForWorker(visited)) {
                        awaitNextVisit(progress, deadline, limits.pollInterval());
                    }
                }
                if (isClosed() || expired()) {
                    throw new IllegalStateException("Compaction host closed or run expired before publication");
                }
                execution.publish();
                var confirmed = history.confirmedTerminal(admission).orElseThrow(() ->
                        new IllegalStateException("Format did not confirm its exact maintenance terminal receipt"));
                return confirmedOutcome(confirmed);
            } catch (RuntimeException failure) {
                // A format can commit atomically but lose the publication acknowledgement.
                // No exception proposes FAILED or a second operation after this boundary.
                try {
                    var confirmed = history.confirmedTerminal(admission);
                    if (confirmed.isPresent()) return confirmedOutcome(confirmed.orElseThrow());
                    if (isClosed() || expired() || Thread.currentThread().isInterrupted()) yieldOwnership();
                } catch (RuntimeException reconciliationFailure) {
                    if (reconciliationFailure != failure) failure.addSuppressed(reconciliationFailure);
                }
                throw failure;
            }
        }

        private Outcome confirmedOutcome(TableMaintenanceRun terminal) {
            if (execution == null || !execution.readyToPublish()
                    || execution.noRewrite() != (terminal.state() == MaintenanceRunState.SKIPPED)) {
                throw new IllegalStateException("Format terminal disposition differs from original settled work");
            }
            return new Outcome(terminal, execution.acknowledgedPublication(), execution.statistics());
        }

        private void retire() {
            closeOriginalPlanning();
            if (!coordination.releaseLocallyDrainedQuery(anchor, Optional.empty())
                    && !coordination.isQueryRetired(runId.toString())) {
                throw new IllegalStateException("Compaction terminal exists but execution retirement is unconfirmed");
            }
            if (guard != null) guard.close();
            if (!leases.release(lease.leaseKey(), lease.holderId(), lease.epoch())) {
                var current = leases.currentHolder(lease.leaseKey());
                if (current.filter(entry -> entry.holderId().equals(lease.holderId())
                        && entry.epoch() == lease.epoch()).isPresent()) {
                    throw new IllegalStateException("Original maintenance lease retirement is unconfirmed");
                }
            }
        }

        private void closeOriginalPlanning() {
            if (execution != null) execution.closePreparation();
            if (planningLease != null) {
                planningLease.close();
                planningLease = null;
            }
        }

        private void abandonUnadmitted() {
            if (guard != null) guard.close();
            if (anchor != null) coordination.releaseQueryOwnership(runId.toString(), coordinatorId);
            if (lease != null) leases.release(lease.leaseKey(), lease.holderId(), lease.epoch());
        }

        private void shutdown() {
            if (handedToRecovery) return;
            if (!mayHaveAdmission) {
                abandonUnadmitted();
                return;
            }
            // A possibly admitted run can only be handed back to recovery.
            yieldOwnership();
        }

        private void yieldOwnership() {
            // Stop renewing and let ordinary recovery retain physical drain facts. No
            // release or new maintenance admission is allowed solely because the visitor stopped.
            closeOriginalPlanning();
            if (guard != null) guard.close();
            if (anchor != null) coordination.yieldExecution(anchor);
            handedToRecovery = true;
        }
    }

    private boolean isClosed() {
        return shutdown.getCount() == 0;
    }

    /** A pending visit waits for a real report hint, its bounded poll fallback or shutdown. */
    private void awaitNextVisit(CompactionRunWakeup progress, Instant deadline, Duration interval) {
        Duration remaining = Duration.between(clock.instant(), deadline);
        if (remaining.isNegative() || remaining.isZero()) return;
        Duration wait = remaining.compareTo(interval) < 0 ? remaining : interval;
        try {
            if (progress.await(wait.toMillis()) == Result.CLOSED || isClosed()) {
                throw new IllegalStateException("Compaction host closed during a pending visit");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Original compaction visitor interrupted; admission remains owned",
                    interrupted);
        }
    }

    /**
     * Periodic deployment-owned visit to the bounded local run set. A failed caller does
     * not keep an idle lease alive after its original deadline. The old durable run remains
     * pending for ordinary recovery; expiry is not physical drain or publication evidence.
     */
    public void expireIdleRuns() {
        var visitor = visitors.readLock();
        visitor.lock();
        try {
            if (!isClosed()) relinquishIdleSessions(Session::expired);
        } finally {
            visitor.unlock();
        }
    }

    private synchronized void sealAdmission() {
        shutdown.countDown();
        active.values().forEach(session -> session.progress.close());
    }

    @Override
    public void close() {
        sealAdmission();
        var visitor = visitors.readLock();
        visitor.lock();
        try {
            relinquishIdleSessions(session -> true);
        } finally {
            visitor.unlock();
        }
    }

    /**
     * Seal new visits and confirm that every previously admitted caller and expiry sweep has
     * stopped using the shared deployment. This is a local process barrier, never proof of
     * physical Worker drain. A timeout preserves the dependencies and allows a later retry.
     */
    public void closeAndDrain(long timeoutMillis) {
        if (timeoutMillis <= 0) throw new IllegalArgumentException("Compaction drain timeout must be positive");
        sealAdmission();
        var drained = visitors.writeLock();
        try {
            if (!drained.tryLock(timeoutMillis, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Compaction visitors still own deployment resources");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for compaction visitors", interrupted);
        }
        try {
            // Retry exact cleanup of any remaining idle session, including a visitor whose own
            // final handoff failed. Do not retire shared dependencies if that cleanup still fails.
            relinquishIdleSessions(session -> true);
        } finally {
            drained.unlock();
        }
    }

    private void relinquishIdleSessions(Predicate<Session> shouldRelinquish) {
        java.util.List<Session> snapshot;
        synchronized (this) {
            snapshot = java.util.List.copyOf(active.values());
        }
        RuntimeException failure = null;
        for (Session session : snapshot) {
            // A busy visitor hands off in its own finally block; neither close nor expiry
            // waits for connector I/O or infers physical drain.
            if (!shouldRelinquish.test(session) || !session.tryEnter()) continue;
            try {
                synchronized (this) {
                    if (active.get(session.tableId) != session) continue;
                }
                session.shutdown();
                remove(session);
            } catch (RuntimeException cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            } finally {
                session.lock.unlock();
            }
        }
        if (failure != null) throw failure;
    }
}
