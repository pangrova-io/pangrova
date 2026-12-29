package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.coordinator.exception.UnsupportedCdcTargetException;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcWriteCommitCoordinator;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.streaming.enums.EventWorkerCapacity;
import org.pangrova.coordinator.streaming.WorkerCdcTaskDispatcher;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.streaming.api.checkpoint.RunningStreamFeed;
import org.pangrova.streaming.api.checkpoint.StreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Consumer;

/**
 * Supervised Coordinator loop for durable CDC publication.
 *
 * <p>It uses the same journal, connector publication authority, task tracker,
 * report validation, and Worker selector as the rest of the Coordinator.
 * Maintenance-only Coordinators stage the same source ranges locally.</p>
 */
final class JournaledCdcRuntime implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(JournaledCdcRuntime.class);
    private static final Duration TASK_TIMEOUT = Duration.ofMinutes(5);
    private static final int RANGES_PER_TASK = 8;
    private static final StageResourceGrant TASK_RESOURCES = StageResourceGrant.newBuilder()
            .setCpuSlots(1)
            .setNativeMemoryBytes(256L * 1024 * 1024)
            .setJvmHeapBytes(256L * 1024 * 1024)
            .build();
    private static final int STREAM_PARALLELISM = 4;
    private static final long RECONCILE_INTERVAL_SECONDS = 5L;
    private static final long SHUTDOWN_TIMEOUT_MS = 30_000L;

    private final StreamStateStore stateStore;
    private final RunningStreamFeed runningStreams;
    private final StreamOffsetStore offsetStore;
    private final CdcSourceRegistry sources;
    private final CoordinatorBootstrapConfig.RealtimeEventIoBudget eventIoBudget;
    private final CatalogRegistry catalogRegistry;
    private final WriteCommitJournal journal;
    private final org.pangrova.query.api.write.WriteAuthorityResolver authorityResolver;
    private final WorkerDispatch workers;
    private final LocalCdcBatchExecutor local;
    private final org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority executionAuthority;
    private final String coordinatorId;
    private final MaintenanceLeadershipBootstrap maintenanceLeadership;
    private final ScheduledExecutorService reconciler;
    private final ExecutorService streams;
    private final CdcStreamAdmission admission = new CdcStreamAdmission(
            STREAM_PARALLELISM, Duration.ofSeconds(RECONCILE_INTERVAL_SECONDS));
    private final CdcReconcileSignals signals;
    private final ConcurrentMap<String, IdleCheckpoint> idleCheckpoints = new ConcurrentHashMap<>();
    private final AtomicBoolean leaderActive = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean closed = new AtomicBoolean();

    JournaledCdcRuntime(
            StreamingBootstrap streaming,
            CatalogRegistry catalogRegistry,
            WriteCommitJournal journal,
            org.pangrova.query.api.write.WriteAuthorityResolver authorityResolver,
            org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority executionAuthority,
            WorkerDispatch workers, LocalCdcBatchExecutor local,
            MaintenanceLeadershipBootstrap maintenanceLeadership, RunningStreamFeed runningStreams) {
        this.runningStreams = java.util.Objects.requireNonNull(runningStreams, "runningStreams");
        this.stateStore = java.util.Objects.requireNonNull(streaming.stateStore(), "stateStore");
        this.offsetStore = java.util.Objects.requireNonNull(streaming.offsetStore(), "offsetStore");
        this.sources = java.util.Objects.requireNonNull(streaming.sourceRegistry(), "sources");
        this.eventIoBudget = streaming.eventIoBudget();
        this.catalogRegistry = java.util.Objects.requireNonNull(catalogRegistry, "catalogRegistry");
        this.journal = java.util.Objects.requireNonNull(journal, "journal");
        this.authorityResolver = java.util.Objects.requireNonNull(authorityResolver, "authorityResolver");
        this.executionAuthority = java.util.Objects.requireNonNull(executionAuthority, "executionAuthority");
        this.coordinatorId = executionAuthority.coordinatorId();
        if ((workers == null) == (local == null)) {
            throw new IllegalArgumentException("CDC requires exactly one batch execution owner");
        }
        this.workers = workers;
        this.local = local;
        this.maintenanceLeadership = java.util.Objects.requireNonNull(maintenanceLeadership, "maintenanceLeadership");
        this.reconciler = Executors.newSingleThreadScheduledExecutor(
                runnable -> new Thread(runnable, "cdc-worker-reconciler"));
        this.streams = Executors.newFixedThreadPool(STREAM_PARALLELISM,
                runnable -> new Thread(runnable, "cdc-worker-stream"));
        this.signals = new CdcReconcileSignals(reconciler,
                () -> !closed.get() && leaderActive.get(), () -> reconcileSafely(false));
    }

    /** A CDC target owns its original range issuer and commit. It cannot borrow a SQL write role. */
    interface CdcPublication {
        long cdcSpoolLimit();
        boolean canPublishCdc(String catalog, String tenant,
                org.pangrova.connector.api.metadata.ConnectorOutputTableHandle output);
        boolean qualifiedCdcTask(org.pangrova.protocol.v2.TaskRequest request);
        Optional<org.pangrova.protocol.catalog.OriginalSdkWriteAdmission> originalCdc(
                org.pangrova.protocol.v2.TaskRequest request);
        void commitCdc(ExecutionAnchor owner, org.pangrova.connector.api.metadata.ConnectorOutputTableHandle output,
                org.pangrova.persistence.query.api.commit.WriteCommitEntry intent);
    }

    record WorkerDispatch(HighAvailabilityCoordinationService coordination,
                          WorkerCdcTaskDispatcher dispatcher, CdcTaskCompletionRegistry completions,
                          Predicate<ExecutionAnchor> durableRetirement,
                          Consumer<CdcPreparedExecution> preparedRecorder,
                          Optional<CdcPublication> originalIceberg) {
        WorkerDispatch(HighAvailabilityCoordinationService coordination, WorkerCdcTaskDispatcher dispatcher,
                CdcTaskCompletionRegistry completions, Predicate<ExecutionAnchor> durableRetirement,
                Consumer<CdcPreparedExecution> preparedRecorder) {
            this(coordination, dispatcher, completions, durableRetirement, preparedRecorder, Optional.empty());
        }

        WorkerDispatch(HighAvailabilityCoordinationService coordination, TaskDispatcher dispatcher,
                WorkerSelector selector, CoordinatorTaskTracker tracker, TaskStatusReceiver receiver,
                QueryStateJournal taskJournal, Consumer<CdcPreparedExecution> preparedRecorder) {
            this(coordination, dispatcher, selector, tracker, receiver, taskJournal, preparedRecorder,
                    Optional.empty());
        }

        WorkerDispatch(HighAvailabilityCoordinationService coordination, TaskDispatcher dispatcher,
                WorkerSelector selector, CoordinatorTaskTracker tracker, TaskStatusReceiver receiver,
                QueryStateJournal taskJournal, Consumer<CdcPreparedExecution> preparedRecorder,
                Optional<CdcPublication> originalIceberg) {
            this(coordination, new WorkerCdcTaskDispatcher(
                    dispatcher, selector, tracker, taskJournal::appendTaskIssuancesSync,
                    request -> originalIceberg.flatMap(runtime -> runtime.originalCdc(request)),
                    request -> originalIceberg.filter(runtime -> runtime.qualifiedCdcTask(request)).isPresent(),
                    originalIceberg.map(CdcPublication::cdcSpoolLimit).orElse(0L)),
                    new CdcTaskCompletionRegistry(tracker), taskJournal.durableRetirement().orElseThrow(() ->
                            new IllegalStateException("Distributed CDC requires durable execution retirement")),
                    java.util.Objects.requireNonNull(preparedRecorder, "preparedRecorder"), originalIceberg);
            receiver.setCdcCompletions(completions);
        }
    }

    void start() {
        runningStreams.start(signals::request);
        reconciler.scheduleWithFixedDelay(() -> reconcileSafely(true),
                RECONCILE_INTERVAL_SECONDS, RECONCILE_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    synchronized void setActive(boolean leader) {
        if (leader && !closed.get()) {
            runningStreams.setActive(true);
            leaderActive.set(true);
            signals.request();
        } else {
            leaderActive.set(false);
            runningStreams.setActive(false);
            idleCheckpoints.clear();
        }
    }

    @Override
    public void close() {
        closed.set(true);
        setActive(false);
        reconciler.shutdownNow();
        streams.shutdownNow();
        ResourceCloser.closeAll(null, runningStreams::close,
                () -> ExecutorDrain.shutdownAndAwait(reconciler, SHUTDOWN_TIMEOUT_MS),
                () -> ExecutorDrain.shutdownAndAwait(streams, SHUTDOWN_TIMEOUT_MS));
    }

    private void reconcileSafely(boolean periodic) {
        if (closed.get() || !leaderActive.get()) return;
        try {
            long term = maintenanceLeadership.activeEpoch();
            if (term <= 0) return;
            var running = runningStreams.snapshot();
            idleCheckpoints.keySet().retainAll(running.keySet());
            admission.offer(running, JournaledCdcRuntime::eligible, streams, state -> {
                try {
                    return executeStream(state, term);
                } catch (RuntimeException | Error failure) {
                    LOG.error("event=cdc_worker_stream_failed stream={}", state.streamName(), failure);
                    return false;
                }
            }, signals::request, periodic);
        } catch (RuntimeException failure) {
            LOG.error("event=cdc_worker_reconcile_failed", failure);
        }
    }

    private static boolean eligible(StreamState state) {
        try {
            return !CdcWriteAuthority.privileges(state).isEmpty();
        } catch (RuntimeException invalidStream) {
            LOG.warn("event=cdc_stream_authority_rejected stream={} error={}",
                    state.streamName(), invalidStream.getMessage());
            return false;
        }
    }

    private boolean executeStream(StreamState state, long maintenanceTerm) {
        if (!leaderActive.get() || maintenanceLeadership.activeEpoch() != maintenanceTerm
                || runningStreams.snapshot().get(state.streamName()) != state) return false;
        var idle = idleCheckpoints.get(state.streamName());
        if (idle != null && !idle.matches(state, maintenanceTerm)) {
            idleCheckpoints.remove(state.streamName(), idle);
            idle = null;
        }
        if (idle == null && !holdsMaintenanceTerm(maintenanceTerm)) return false;

        try {
            // A cold or invalidated stream reconciles its journal even when the broker is unavailable.
            var starts = idle == null ? loadStartOffsets(state, maintenanceTerm) : Map.<TopicPartitionOffset, Long>of();
            // Reconcile earlier accepted receipts first, but never stage new ranges with invalid saved policy.
            state.batchOffsetsPerPartition();
            try (var reader = sources.open(state.sourceProvider(), state.checkpointId(), state.sourceProperties())) {
                var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
                if (idle != null) {
                    // The hint can rule out work. A changed source view always reloads durable authority.
                    if (idle.source().equals(observed)) return false;
                    idleCheckpoints.remove(state.streamName(), idle);
                    if (!holdsMaintenanceTerm(maintenanceTerm)) return false;
                    starts = loadStartOffsets(state, maintenanceTerm);
                }
                return executeObservedStream(state, reader, observed, starts, maintenanceTerm);
            }
        } catch (RuntimeException | Error failure) {
            idleCheckpoints.remove(state.streamName());
            throw failure;
        }
    }

    private boolean holdsMaintenanceTerm(long term) {
        return leaderActive.get() && maintenanceLeadership.verifiedActiveEpoch() == term;
    }

    private Map<TopicPartitionOffset, Long> loadStartOffsets(StreamState state, long maintenanceTerm) {
        Map<TopicPartitionOffset, Long> starts = new HashMap<>(offsetStore.loadOffsets(state.streamName()));
        recoverCommittedCheckpoint(state, starts, maintenanceTerm);
        return starts;
    }

    private boolean executeObservedStream(StreamState state, CdcSourceReader reader,
            CdcTaskPlanner.SourceOffsets observed, Map<TopicPartitionOffset, Long> starts, long maintenanceTerm) {
        var frozen = freezeSourceCheckpoint(state, reader, observed, starts, offsetStore,
                () -> requireCurrentStream(state, maintenanceTerm));
        observed = frozen.source();
        starts = frozen.positions();
        if (observed.isIdle(starts)) {
            idleCheckpoints.put(state.streamName(), new IdleCheckpoint(
                    state.tenantId(), state.checkpointId(), state.epoch(), maintenanceTerm, observed));
            return false;
        }
        var reference = QualifiedTableName.resolve(List.of(state.targetTable().split("\\.")));
        CatalogHandle catalog = catalogRegistry.getCatalog(reference.catalog());
        if (catalog == null) {
            throw new IllegalStateException("CDC target catalog is unavailable: " + reference.catalog());
        }
        ConnectorSession session = StreamingBootstrap.sessionFor(state);
        ConnectorMetadata metadata = catalog.getMetadata(session);
        return executeOwnedBatch(state, catalog, session, metadata, reader, starts, observed, maintenanceTerm);
    }

    /** One actual provider observation with the complete frozen durable next-offset vector. */
    record FrozenSourceCheckpoint(CdcTaskPlanner.SourceOffsets source, Map<TopicPartitionOffset, Long> positions) {
        FrozenSourceCheckpoint {
            positions = Map.copyOf(positions);
        }
    }

    /** The caller has reconciled the original journal before obtaining its observed checkpoint. */
    static FrozenSourceCheckpoint freezeSourceCheckpoint(StreamState state, CdcSourceReader reader,
            CdcTaskPlanner.SourceOffsets observed, Map<TopicPartitionOffset, Long> starts,
            StreamOffsetStore offsetStore, Runnable requireCurrent) {
        var selection = selectInitialPositions(reader, observed, starts, requireCurrent);
        observed = selection.source();
        var positions = selection.positions();
        starts = offsetStore.freezeObservedPositions(state, observed.inventory(), positions);
        observed.requireCompleteCheckpoint(starts);
        return new FrozenSourceCheckpoint(observed, starts);
    }

    record InitialPositions(CdcTaskPlanner.SourceOffsets source,
                            Map<TopicPartitionOffset, CdcInitialPosition> positions) {}

    static InitialPositions selectInitialPositions(CdcSourceReader reader, CdcTaskPlanner.SourceOffsets observed,
            Map<TopicPartitionOffset, Long> starts, Runnable requireCurrent) {
        var uninitialized = observed.uninitialized(starts);
        Map<TopicPartitionOffset, CdcInitialPosition> positions = Map.of();
        if (!uninitialized.isEmpty()) {
            requireCurrent.run();
            positions = reader.initialPositions(uninitialized);
            if (!uninitialized.equals(positions.keySet())) {
                throw new IllegalStateException("CDC initial positions differ from uninitialized partitions");
            }
            // Initial selection and the current bounds must describe the same observed source.
            var refreshed = CdcTaskPlanner.SourceOffsets.observe(reader);
            if (!observed.sameMembership(refreshed)) {
                throw new IllegalStateException("CDC source changed during initial position observation");
            }
            var candidate = new HashMap<>(starts);
            positions.forEach((partition, position) -> candidate.put(partition, position.nextOffset()));
            refreshed.requireCompleteCheckpoint(candidate);
            observed = refreshed;
        }
        requireCurrent.run();
        return new InitialPositions(observed, Map.copyOf(positions));
    }

    private record IdleCheckpoint(String tenantId, String checkpointId, long streamEpoch, long maintenanceTerm,
            CdcTaskPlanner.SourceOffsets source) {
        boolean matches(StreamState state, long term) {
            return term == maintenanceTerm && state.epoch() == streamEpoch
                    && state.tenantId().equals(tenantId) && state.checkpointId().equals(checkpointId);
        }
    }

    EventWorkerCapacity eventWorkerCapacity(String tenantId) {
        long term = maintenanceLeadership.activeEpoch();
        if (closed.get() || !leaderActive.get() || term <= 0) return EventWorkerCapacity.UNOBSERVED;
        var capacity = workers == null || !eventIoBudget.enabled() ? EventWorkerCapacity.DISABLED
                : eligibleEventWorkers(tenantId) == 0 ? EventWorkerCapacity.BACKPRESSURED
                : EventWorkerCapacity.AVAILABLE;
        return !closed.get() && holdsMaintenanceTerm(term) ? capacity : EventWorkerCapacity.UNOBSERVED;
    }

    private int eligibleEventWorkers(String tenantId) {
        return workers.dispatcher().eligibleWorkers(tenantId, TASK_RESOURCES);
    }

    private boolean executeOwnedBatch(
            StreamState state, CatalogHandle catalog, ConnectorSession session, ConnectorMetadata metadata,
            CdcSourceReader reader, Map<TopicPartitionOffset, Long> starts,
            CdcTaskPlanner.SourceOffsets observed, long maintenanceTerm) {
        int taskLimit = CdcPreparedExecution.MAX_TASKS;
        if (state.targetKind() == org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE
                && workers != null && eventIoBudget.enabled()) {
            // Do not mint an execution owner or connector write during a transient capacity gap.
            // The next maintenance visit re-observes both the source and the live tenant pool.
            int ready = eligibleEventWorkers(state.tenantId());
            if (ready == 0) return false;
            taskLimit = Math.min(ready, taskLimit);
        }
        String executionId = "cdc-" + state.streamName() + "-" + state.epoch() + "-" + UUID.randomUUID();
        ExecutionAnchor anchor = acquire(executionId);
        try {
            long controlEpoch = workers == null ? maintenanceTerm : workers.coordination().getCurrentEpoch();
            var owner = new BatchOwner(anchor, controlEpoch, maintenanceTerm, taskLimit);
            requireCurrentOwner(state, owner);
            boolean progressed = executeBatch(state, catalog, session, metadata, reader, starts, observed, owner);
            // A successful batch has committed and acknowledged its offsets, and all issued tasks or
            // local stage work have exited. Retire that exact grant before discarding its task history.
            if (workers == null) retireLocalCompletion(anchor, executionAuthority);
            else retireWorkerCompletion(anchor, workers.coordination(), workers.durableRetirement());
            return progressed;
        } catch (RuntimeException | Error failure) {
            try {
                if (workers != null || journal.getEntry(executionId).isPresent()) {
                    yieldAnchor(anchor);
                } else {
                    release(anchor);
                }
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private ExecutionAnchor acquire(String executionId) {
        if (workers == null) {
            return executionAuthority.acquireNew(executionId).orElseThrow(() ->
                    new IllegalStateException("Could not acquire CDC execution ownership: " + executionId));
        }
        if (!workers.coordination().acquireQueryOwnership(executionId, coordinatorId)) {
            throw new IllegalStateException("Could not acquire CDC execution ownership: " + executionId);
        }
        return workers.coordination().requireExecutionAnchor(executionId);
    }

    private void release(ExecutionAnchor anchor) {
        executionAuthority.release(anchor);
    }

    static void retireLocalCompletion(ExecutionAnchor anchor,
            org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority authority) {
        confirmRetirement(anchor, () -> authority.releaseLocallyDrained(anchor),
                () -> authority.backend().isQueryRetired(anchor.executionId()));
    }

    static void retireWorkerCompletion(ExecutionAnchor anchor, HighAvailabilityCoordinationService coordination,
            Predicate<ExecutionAnchor> durableRetirement) {
        confirmRetirement(anchor, () -> coordination.releaseLocallyDrainedQuery(anchor, Optional.of(durableRetirement)),
                () -> coordination.isQueryRetired(anchor.executionId()));
    }

    private static void confirmRetirement(ExecutionAnchor anchor, BooleanSupplier retire, BooleanSupplier isRetired) {
        try {
            if (retire.getAsBoolean()) return;
        } catch (RuntimeException failure) {
            // The transaction can commit even when the caller loses its response. Only an exact
            // durable positive receipt permits completion; never repeat a purge or infer a drain.
            try {
                if (isRetired.getAsBoolean()) return;
            } catch (RuntimeException readFailure) {
                if (readFailure != failure) failure.addSuppressed(readFailure);
            }
            throw failure;
        }
        if (!isRetired.getAsBoolean()) {
            throw new IllegalStateException("CDC execution retirement remains pending: " + anchor.executionId());
        }
    }

    private void yieldAnchor(ExecutionAnchor anchor) {
        if (workers == null) executionAuthority.yield(anchor);
        else workers.coordination().yieldExecution(anchor);
    }

    private boolean executeBatch(
            StreamState state, CatalogHandle catalog, ConnectorSession session, ConnectorMetadata metadata,
            CdcSourceReader reader, Map<TopicPartitionOffset, Long> starts,
            CdcTaskPlanner.SourceOffsets observed, BatchOwner owner) {
        ExecutionAnchor anchor = owner.anchor();
        boolean events = state.targetKind() == org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE;
        CdcWriteAuthority.CdcWritePlan writePlan;
        try {
            if (events && (local != null || !eventIoBudget.enabled())) {
                throw new UnsupportedCdcTargetException(
                        "Realtime event tables require admitted Native Workers and explicit object I/O budgets");
            }
            writePlan = CdcWriteAuthority.allocate(state, catalog, metadata, session, authorityResolver);
        } catch (UnsupportedCdcTargetException rejection) {
            // No connector write or task exists yet. Fence the exact stream revision, then retire
            // this execution normally. A transient Worker outage never reaches this transition.
            failStreamRevision(state, owner, rejection.getMessage());
            LOG.warn("event=cdc_target_rejected stream={} epoch={}", state.streamName(), state.epoch(), rejection);
            return false;
        }
        var originalCdc = originalCdcRole(state, writePlan);
        String targetTableUuid = writePlan.outputHandle().tableIdentity()
                .filter(identity -> identity.hasFormatUuid())
                .map(org.pangrova.connector.api.metadata.table.TableIdentity::formatTableUuid)
                .orElseThrow(() -> new IllegalStateException("CDC target has no durable format table UUID"));
        long baseSnapshotId = writePlan.outputHandle().writeBaseSnapshotId().orElse(-1L);
        TaskAttemptId baseAttempt = TaskAttemptId.newBuilder()
                .setQueryOrJobId(anchor.executionId())
                .setTaskId(anchor.executionId() + "-task")
                .setPlanEpoch(1)
                .setFencingToken(anchor.fencingToken())
                .setControlEpoch(owner.controlEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken()))
                .build();
        SecurityContext security = SecurityContext.newBuilder()
                .setTenantId(state.tenantId())
                .setPrincipal(state.creatorIdentity())
                .build();
        var grantBuilder = TASK_RESOURCES.toBuilder().setGrantId(anchor.executionId() + ":grant");
        if (events) eventIoBudget.apply(grantBuilder);
        StageResourceGrant grant = grantBuilder.build();
        // Observe the persisted scheduling hint after freezing the current checkpoint.
        // No process-local cursor can be lost at a Coordinator failover.
        var startAfter = observed.startAfterOldestPending(starts, offsetStore.partitionAdvanceOrder(state));
        CdcTaskPlanner.CdcTaskPlan plan = CdcTaskPlanner.plan(
                state, observed, writePlan, starts, StreamState.MAX_BATCH_OFFSETS_PER_PARTITION,
                StreamState.MAX_BATCH_OFFSETS_PER_PARTITION, originalCdc.isPresent() ? 1 : RANGES_PER_TASK,
                new CdcTaskPlanner.BatchWindow(originalCdc.isPresent() ? 1 : owner.taskLimit(), startAfter,
                        owner.maintenanceEpoch()),
                baseAttempt, security, grant,
                System.currentTimeMillis() + TASK_TIMEOUT.toMillis(),
                targetTableUuid, baseSnapshotId);
        if (plan.tasks().isEmpty()) return false;
        var publisher = (CdcWriteCommitCoordinator.Publisher) intent -> {
            requireCurrentOwner(state, owner);
            if (originalCdc.isPresent()) {
                originalCdc.orElseThrow().commitCdc(anchor, writePlan.outputHandle(), intent);
            } else if (writePlan.outputHandle()
                    instanceof org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle) {
                org.pangrova.coordinator.streaming.RealtimeCdcPublication.publish(
                        journal, metadata, session, writePlan.outputHandle(), intent, anchor.fencingToken());
            } else {
                var context = metadata.requiresPublicationClaim()
                        ? journal.publicationContext(intent, anchor.fencingToken())
                        : intent.commitContext();
                metadata.finishDistributedWrite(session, writePlan.outputHandle(), intent.fragments(), context);
            }
        };
        var acknowledger = (CdcWriteCommitCoordinator.OffsetAcker) (actualSource, fingerprint) -> {
            requireMaintenanceTerm(state, owner.maintenanceEpoch());
            requireExecutionOwner(owner);
            offsetStore.acknowledgeCommitted(state, fingerprint);
        };
        if (local != null) {
            local.execute(state, catalog, session, reader, writePlan, plan, anchor,
                    () -> !leaderActive.get() || maintenanceLeadership.activeEpoch() != owner.maintenanceEpoch()
                            || !sameStreamRevision(state, runningStreams.snapshot().get(state.streamName())),
                    () -> requireCurrentOwner(state, owner), publisher, acknowledger,
                    offsetStore.watermarkEnrollment(state));
            return true;
        }
        CdcStreamExecution execution = new CdcStreamExecution(
                request -> {
                    requireCurrentStream(state, owner.maintenanceEpoch());
                    if (workers.coordination().getActiveLeaderEpoch() != owner.controlEpoch()) {
                        throw lostOwner(anchor);
                    }
                    workers.dispatcher().dispatch(request);
                }, workers.completions(), journal, publisher, acknowledger,
                TASK_TIMEOUT, offsetStore.watermarkEnrollment(state), workers.preparedRecorder());
        try {
            execution.execute(plan, writePlan, state, session, baseSnapshotId,
                    System.currentTimeMillis(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                    () -> {
                        requireCurrentOwner(state, owner);
                        return reader.exactInventory().orElseThrow(() ->
                                new IllegalStateException("CDC post-staging physical source is unavailable"));
                    });
        } catch (org.pangrova.common.exception.PangrovaException failure) {
            if (events && failure.getErrorCode()
                    == org.pangrova.common.enums.PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED) {
                // The worker rejected a fixed grant. Sibling tasks may still be draining, so yield the
                // execution through the normal failure path even after fencing the stream revision.
                failStreamRevision(state, owner, failure.getMessage());
            }
            throw failure;
        }
        LOG.info("event=cdc_worker_stream_committed stream={} tasks={}", state.streamName(), plan.tasks().size());
        return true;
    }

    private void failStreamRevision(StreamState state, BatchOwner owner, String reason) {
        requireCurrentOwner(state, owner);
        var failed = state.withError(reason).toBuilder().epoch(Math.incrementExact(state.epoch())).build();
        stateStore.saveStateIfEpoch(failed, state.epoch());
    }

    private Optional<CdcPublication> originalCdcRole(StreamState state,
            CdcWriteAuthority.CdcWritePlan plan) {
        if (!plan.outputHandle().requiresOriginalSdkPublication()) return Optional.empty();
        var qualified = QualifiedTableName.resolve(List.of(state.targetTable().split("\\.")));
        var installed = workers == null ? Optional.<CdcPublication>empty()
                : workers.originalIceberg();
        var runtime = installed.filter(role -> role.canPublishCdc(
                qualified.catalog(), state.tenantId(), plan.outputHandle()));
        if (runtime.isEmpty()) {
            throw new UnsupportedOperationException("Original CDC requires its explicitly qualified SDK Worker role");
        }
        return runtime;
    }

    private void recoverCommittedCheckpoint(
            StreamState state, Map<TopicPartitionOffset, Long> offsets, long maintenanceTerm) {
        var checkpoint = journal.findCdcCheckpoint(state.tenantId(), state.streamName(), state.checkpointId())
                .orElse(null);
        if (checkpoint == null) return;
        if (local != null && checkpoint.state() == WriteCommitState.PENDING) {
            local.recover(checkpoint, () -> requireCurrentStream(state, maintenanceTerm));
            checkpoint = journal.findCdcCheckpoint(state.tenantId(), state.streamName(), state.checkpointId())
                    .orElse(null);
            if (checkpoint == null) return;
        }
        if (checkpoint.state() == WriteCommitState.PENDING) {
            throw new IllegalStateException("CDC publication must be reconciled before admitting another batch: "
                    + checkpoint.queryId());
        }
        requireMaintenanceTerm(state, maintenanceTerm);
        // Normal completion records no-deferred-work before offset acknowledgement.
        // Only a genuinely unfinished checkpoint requires reloading its exact redo.
        if (checkpoint.cdcSource().ranges().stream().anyMatch(range -> offsets.getOrDefault(
                new TopicPartitionOffset(range.topic(), range.partition()), -1L) < range.endOffset())) {
            CdcWriteCommitCoordinator.reconcileNoDeferredWork(journal, checkpoint);
        }
        var recovered = offsetStore.acknowledgeCommitted(state, checkpoint.commitFingerprint());
        if (!recovered.equals(offsets)) {
            offsets.clear();
            offsets.putAll(recovered);
            LOG.info("event=cdc_worker_checkpoint_restored stream={} queryId={}",
                    state.streamName(), checkpoint.queryId());
        }
    }

    private void requireCurrentOwner(StreamState state, BatchOwner owner) {
        requireCurrentStream(state, owner.maintenanceEpoch());
        requireExecutionOwner(owner);
    }

    private void requireExecutionOwner(BatchOwner owner) {
        ExecutionAnchor anchor = owner.anchor();
        boolean current = workers == null
                ? executionAuthority.backend().current(anchor.executionId())
                        .filter(actual -> actual.fencingToken() == anchor.fencingToken()
                                && actual.ownerId().equals(anchor.ownerId())
                                && actual.ownerIncarnation().equals(anchor.ownerIncarnation())).isPresent()
                : workers.coordination().getActiveLeaderEpoch() == owner.controlEpoch()
                        && workers.coordination().validateDurableExecutionToken(
                                anchor.executionId(), anchor.fencingToken());
        if (owner.controlEpoch() <= 0 || !current) {
            throw lostOwner(anchor);
        }
    }

    private static IllegalStateException lostOwner(ExecutionAnchor anchor) {
        return new IllegalStateException("CDC execution lost its current owner: " + anchor.executionId());
    }

    private record BatchOwner(ExecutionAnchor anchor, long controlEpoch, long maintenanceEpoch, int taskLimit) {}

    private void requireCurrentStream(StreamState state, long maintenanceTerm) {
        requireMaintenanceTerm(state, maintenanceTerm);
        if (stateStore.loadState(state.streamName())
                .filter(current -> sameStreamRevision(state, current)).isEmpty()) {
            throw new IllegalStateException("CDC stream changed or lost maintenance leadership: " + state.streamName());
        }
    }

    /** The feed is only an advisory prompt to stop local staging; publication still reloads durable state. */
    static boolean sameStreamRevision(StreamState expected, StreamState current) {
        return current != null && current.tenantId().equals(expected.tenantId())
                && current.checkpointId().equals(expected.checkpointId())
                && current.epoch() == expected.epoch()
                && current.lifecycleState() == expected.lifecycleState();
    }

    private void requireMaintenanceTerm(StreamState state, long term) {
        if (!holdsMaintenanceTerm(term)) {
            throw new IllegalStateException("CDC stream lost maintenance leadership: " + state.streamName());
        }
    }
}
