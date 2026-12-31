package org.pangrova.coordinator.task;

import org.pangrova.coordinator.enums.ScheduledTaskState;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.lifecycle.QueryOperation;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.scheduler.api.speculation.TaskDuration;

/**
 * Owns issued task identities, state machines and exact physical-drain receipts.
 * Local publication is serialized with issuance sealing; transport operations run outside that gate.
 */
@ThreadSafe
public class CoordinatorTaskTracker implements CompactionTaskDispatch, CompactionTaskReports {

    private final ConcurrentHashMap<String, ConcurrentHashMap<String, TaskStateMachine>> queryTasks =
            new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, String> taskWorkerAssignment =
            new ConcurrentHashMap<>();

    /** Reverse index: workerId -> set of queryIds with active tasks on that worker. */
    private final ConcurrentHashMap<String, Set<String>> workerQueryIndex =
            new ConcurrentHashMap<>();

    private final TaskTimingTracker timingTracker = new TaskTimingTracker();
    private final Object drainRetirementLock = new Object();

    /** Atomic task identity used for status fencing and optional speculative cloning. */
    private final TaskIdentityRegistry taskIdentityStore;

    public CoordinatorTaskTracker() {
        this(new TaskIdentityRegistry());
    }

    CoordinatorTaskTracker(TaskIdentityRegistry taskIdentityStore) {
        this.taskIdentityStore = java.util.Objects.requireNonNull(taskIdentityStore);
        taskIdentityStore.onConnectorOperationExit(this::notifyQueryDrainProgress);
    }

    /** Registers a logical task under the query issuance authority. */
    public void registerTask(String queryId, String taskId) {
        taskIdentityStore.registerLogicalTask(queryId, () -> {
            var tasks = queryTasks.computeIfAbsent(queryId, k -> new ConcurrentHashMap<>());
            var candidate = new TaskStateMachine();
            if (tasks.putIfAbsent(taskId, candidate) != null) {
                throw new IllegalStateException("Task already registered: queryId=" + queryId + ", taskId=" + taskId);
            }
            try {
                timingTracker.registerTaskQuery(taskId, queryId);
            } catch (RuntimeException | Error failure) {
                tasks.remove(taskId, candidate);
                if (tasks.isEmpty()) queryTasks.remove(queryId, tasks);
                timingTracker.clearTaskTracking(taskId);
                throw failure;
            }
        });
    }

    /** Rolls back only before transport entry; an ambiguous HTTP failure may leave a real Worker owner. */
    public void unregisterUndispatchedTask(String queryId, String taskId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null) {
            return;
        }
        TaskStateMachine state = tasks.get(taskId);
        if (state == null) {
            return;
        }
        if (state.getState() != ScheduledTaskState.PENDING
                && state.getState() != ScheduledTaskState.SCHEDULED) {
            throw new IllegalStateException(
                    "cannot unregister a started task: " + taskId);
        }
        taskIdentityStore.remove(taskId);
        if (tasks.remove(taskId, state)) {
            if (tasks.isEmpty()) {
                queryTasks.remove(queryId, tasks);
            }
            taskWorkerAssignment.remove(taskId);
            timingTracker.clearTaskTracking(taskId);
            notifyQueryDrainProgress(queryId);
        }
    }

    /** Records the Worker selected for a task. */
    public void assignWorker(String taskId, String workerId) {
        taskWorkerAssignment.put(taskId, workerId);
        // Maintain reverse index: find queryId from timing tracker and add to worker index
        String queryId = timingTracker.getQueryIdForTask(taskId);
        if (queryId != null) {
            workerQueryIndex.computeIfAbsent(workerId,
                    k -> ConcurrentHashMap.newKeySet()).add(queryId);
        }
    }

    public String getWorkerForTask(String taskId) {
        return taskWorkerAssignment.get(taskId);
    }

    /** Removes a pre-dispatch assignment only when it still names the expected worker. */
    public boolean unassignWorker(String taskId, String workerId) {
        return taskWorkerAssignment.remove(taskId, workerId);
    }

    public void markScheduled(String queryId, String taskId) {
        TaskStateMachine sm = getStateMachine(queryId, taskId);
        sm.tryTransition(ScheduledTaskState.SCHEDULED);
    }

    /** Returns whether the reported state is accepted, including an exact idempotent state observation. */
    public boolean updateTaskState(String queryId, String taskId, String workerState) {
        TaskStateMachine sm = getStateMachine(queryId, taskId);
        ScheduledTaskState target = TaskLogicalCompletion.mapWorkerState(workerState);
        boolean transitioned = sm.tryTransition(target);
        boolean accepted = transitioned || sm.getState() == target;
        if (transitioned && target == ScheduledTaskState.FINISHED) {
            timingTracker.recordTaskFinish(taskId);
        }
        if (accepted && (target == ScheduledTaskState.FAILED
                || target == ScheduledTaskState.ABANDONED)) {
            completeTaskFutureIfTerminal(taskId, sm);
        }
        return accepted;
    }

    /** Loss detection operates on an earlier snapshot. A finished or retired attempt cannot fail its query. */
    public boolean markLostTaskFailed(String queryId, String taskId) {
        TaskStateMachine sm = findStateMachine(queryId, taskId);
        if (sm == null) return false;
        if (sm.tryTransition(ScheduledTaskState.FAILED) || sm.getState() == ScheduledTaskState.FAILED) {
            completeTaskFutureIfTerminal(taskId, sm);
            return true;
        }
        return false;
    }

    /** Completes the task future after an accepted terminal state. */
    public void signalTaskTerminal(String queryId, String taskId) {
        TaskStateMachine sm = findStateMachine(queryId, taskId);
        if (sm != null) {
            completeTaskFutureIfTerminal(taskId, sm);
        }
    }

    private TaskStateMachine findStateMachine(String queryId, String taskId) {
        var tasks = queryTasks.get(queryId);
        return tasks != null ? tasks.get(taskId) : null;
    }

    /** Returns whether every registered task has finished successfully. */
    public boolean allTasksFinished(String queryId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null || tasks.isEmpty()) {
            return false;
        }
        for (TaskStateMachine sm : tasks.values()) {
            if (sm.getState() != ScheduledTaskState.FINISHED) {
                return false;
            }
        }
        return true;
    }

    /** Returns whether the query has a failed task. */
    public boolean hasFailedTask(String queryId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null) {
            return false;
        }
        for (TaskStateMachine sm : tasks.values()) {
            if (sm.getState() == ScheduledTaskState.FAILED) {
                return true;
            }
        }
        return false;
    }

    public ScheduledTaskState getTaskState(String queryId, String taskId) {
        return getStateMachine(queryId, taskId).getState();
    }

    /** Returns queries with active tasks assigned to a Worker. */
    public Set<String> getQueriesForWorker(String workerId) {
        Set<String> indexed = workerQueryIndex.get(workerId);
        if (indexed != null && !indexed.isEmpty()) {
            // Filter indexed results to only include queries with active tasks,
            // since the index is not pruned on terminal state transitions.
            Set<String> active = new HashSet<>();
            for (String queryId : indexed) {
                ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
                if (tasks != null && hasActiveTaskOnWorker(tasks, workerId)) {
                    active.add(queryId);
                }
            }
            return active;
        }
        // Fallback: full scan if index is empty (should not happen in normal flow)
        Set<String> affected = new HashSet<>();
        for (Map.Entry<String, ConcurrentHashMap<String, TaskStateMachine>> queryEntry : queryTasks.entrySet()) {
            if (hasActiveTaskOnWorker(queryEntry.getValue(), workerId)) {
                affected.add(queryEntry.getKey());
            }
        }
        return affected;
    }

    /** Returns the task identities currently tracked for a query. */
    public Set<String> getTaskIds(String queryId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null) {
            return Set.of();
        }
        return Set.copyOf(tasks.keySet());
    }

    /** Visits running task IDs without copying the query's task catalog or consulting durable state. */
    public void visitRunningTasks(String queryId, java.util.function.Consumer<String> visitor) {
        var tasks = queryTasks.get(queryId);
        if (tasks == null) return;
        tasks.forEach((taskId, state) -> {
            if (state.getState() == ScheduledTaskState.RUNNING) visitor.accept(taskId);
        });
    }

    /** Reads the frozen target for a non-drained physical scan still observed running. */
    public IssuedTask runningReadTarget(String queryId, String taskId) {
        var state = findStateMachine(queryId, taskId);
        return state != null && state.getState() == ScheduledTaskState.RUNNING
                ? taskIdentityStore.liveReadTarget(taskId, queryId) : null;
    }

    /** Dataset may publish its accepted Flight receipt only while the exact issued result is undrained. */
    public boolean retainsDirectReadResult(SubmitTaskRequest request, WorkerInfo worker) {
        return taskIdentityStore.retainsDirectReadResult(request, worker);
    }

    /** Original read-only history proof may observe an entered attempt before its network ACK. */
    public IssuedTask enteredHistoryReadTarget(String queryId, String taskId) {
        var issued = taskIdentityStore.liveReadTarget(taskId, queryId);
        if (issued == null) return null;
        var original = issued.request().taskRequest();
        return original.getSplitsCount() == 1 && original.getSplits(0).hasFileDetail()
                && original.getSplits(0).getFileDetail().hasLanceRealtimeHistory() ? issued : null;
    }

    /** Returns the exact entered attempt only; Blob admission separately checks its held source and role. */
    public IssuedTask enteredRetainedReadTarget(String queryId, String taskId) {
        return taskIdentityStore.liveReadTarget(taskId, queryId);
    }

    /** The exact entered, undrained source-free generated witness leaf, never an ordinary or Blob read. */
    public IssuedTask enteredGeneratedWitnessReadTarget(String queryId, String taskId) {
        return taskIdentityStore.liveGeneratedWitnessTarget(taskId, queryId);
    }

    /** Returns the most recently started task identity, when available. */
    public String getLatestStartedTaskId(String queryId) {
        Set<String> taskIds = getTaskIds(queryId);
        if (taskIds.isEmpty()) {
            return null;
        }
        String latest = null;
        Instant latestTime = null;
        for (String taskId : taskIds) {
            Instant startTime = timingTracker.getStartTime(taskId);
            if (startTime != null && (latestTime == null || startTime.isAfter(latestTime))) {
                latestTime = startTime;
                latest = taskId;
            }
        }
        return latest != null ? latest : taskIds.stream()
                .max(java.util.Comparator.naturalOrder())
                .orElse(null);
    }

    /** Groups a Worker's active task identities by query. */
    public Map<String, Set<String>> getActiveTasksByQueryForWorker(String workerId) {
        Map<String, Set<String>> result = new HashMap<>();
        for (Map.Entry<String, ConcurrentHashMap<String, TaskStateMachine>> queryEntry : queryTasks.entrySet()) {
            String queryId = queryEntry.getKey();
            for (Map.Entry<String, TaskStateMachine> taskEntry : queryEntry.getValue().entrySet()) {
                String taskId = taskEntry.getKey();
                String assignedWorker = taskWorkerAssignment.get(taskId);
                if (workerId.equals(assignedWorker) && !taskEntry.getValue().isTerminal()) {
                    result.computeIfAbsent(queryId, k -> new HashSet<>()).add(taskId);
                }
            }
        }
        return result;
    }

    // --- Delegation to TaskTimingTracker ---

    public void setDeadline(String taskId, Instant deadline) {
        timingTracker.setDeadline(taskId, deadline);
    }

    public Map<String, String> getTimedOutTasks(Instant now) {
        return timingTracker.getTimedOutTasks(now, this::isNonTerminal);
    }

    public void removeDeadline(String taskId) {
        timingTracker.removeDeadline(taskId);
    }

    public void recordTaskStart(String taskId, String stageId) {
        timingTracker.recordTaskStart(taskId, stageId);
    }

    public void recordTaskStart(String taskId, String stageId, Instant startTime) {
        timingTracker.recordTaskStart(taskId, stageId, startTime);
    }

    public List<TaskDuration> getTaskDurationSnapshots(
            String queryId, String stageId, Set<String> speculativeTaskIds, Instant now) {
        return timingTracker.getTaskDurationSnapshots(
                queryTasks.get(queryId), stageId, speculativeTaskIds, now);
    }

    /** Returns stage IDs with running tasks. */
    public Set<String> getRunningStageIds(String queryId) {
        return timingTracker.getRunningStageIds(queryTasks.get(queryId));
    }

    public void clearTaskTracking(String taskId) {
        timingTracker.clearTaskTracking(taskId);
        // Logical terminal timing is not evidence that the issued Native owner
        // exited. Keep its request until exact release evidence permits retirement.
    }

    /** Retires a settled logical task without losing retained physical-exit evidence. */
    public void unregisterSettledTask(String queryId, String taskId) {
        synchronized (drainRetirementLock) {
            ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
            if (tasks != null) {
                TaskStateMachine state = tasks.get(taskId);
                if (state != null && !state.isTerminal()) {
                    throw new IllegalStateException("cannot unregister a non-terminal task: " + taskId);
                }
            }
            // Settled-task compaction and exact drain retirement share one lock;
            // otherwise the latter can read a request that this call discards.
            taskIdentityStore.remove(taskId);
            if (tasks != null) {
                tasks.remove(taskId);
                if (tasks.isEmpty()) {
                    queryTasks.remove(queryId, tasks);
                }
            }
            taskWorkerAssignment.remove(taskId);
            timingTracker.clearTaskTracking(taskId);
        }
    }

    /** Proves that the exact attempt's logical state was retired with a real drain receipt. */
    public boolean isRetiredDrainedAttempt(String queryId, String taskId, TaskAttemptDescriptor attempt) {
        synchronized (drainRetirementLock) {
            return findStateMachine(queryId, taskId) == null
                    && taskIdentityStore.executionDrainReceipt(taskId)
                            .filter(receipt -> receipt.getAttempt().getQueryOrJobId().equals(queryId)
                                    && TaskAttemptDescriptor.from(receipt.getAttempt()).equals(attempt)).isPresent();
        }
    }

    /** Retires execution resources without awarding rejected durable publication a DAG win. */
    public void unregisterDrainedTask(org.pangrova.protocol.v2.TaskReport receipt) {
        synchronized (drainRetirementLock) {
            unregisterDrainedTaskOwned(receipt);
        }
    }

    /** Retires the currently retained drain receipt under the same lock as compaction. */
    public boolean unregisterRecordedDrainedTask(String taskId) {
        synchronized (drainRetirementLock) {
            var receipt = taskIdentityStore.executionDrainReceipt(taskId);
            if (receipt.isEmpty()) return false;
            unregisterDrainedTaskOwned(receipt.orElseThrow());
            return true;
        }
    }

    private void unregisterDrainedTaskOwned(org.pangrova.protocol.v2.TaskReport receipt) {
        String taskId = receipt.getAttempt().getTaskId();
        var retained = taskIdentityStore.executionDrainReceipt(taskId).orElseThrow(() ->
                new IllegalStateException("Cannot retire execution without its retained exact drain receipt"));
        var request = taskIdentityStore.request(taskId);
        if (request == null) {
            if (!org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(retained)
                    .equals(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals
                            .compactExecutionDrainReceipt(receipt))) {
                throw new IllegalArgumentException("Execution drain receipt changed");
            }
            return; // Concurrent cleanup already compacted this exact released owner.
        }
        if (!retained.equals(receipt)) throw new IllegalArgumentException("Execution drain receipt changed");
        if (!request.taskRequest().getAttempt().equals(receipt.getAttempt())) {
            throw new IllegalStateException("Execution drain receipt lost its exact issued request");
        }
        String executionId = receipt.getAttempt().getQueryOrJobId();
        var tasks = queryTasks.get(executionId);
        if (tasks != null) {
            var state = tasks.remove(taskId);
            if (state != null && !state.completionSignal().isDone()) {
                state.completionSignal().completeExceptionally(new java.util.concurrent.CancellationException(
                        "Execution owner drained without an accepted publication completion"));
            }
            if (tasks.isEmpty()) queryTasks.remove(executionId, tasks);
        }
        taskWorkerAssignment.remove(taskId);
        timingTracker.clearTaskTracking(taskId);
        taskIdentityStore.compactDrainedTask(taskId, request, receipt);
    }

    // --- Task identity store (status fencing and speculative cloning) ---

    /** Stores the exact issued request for status fencing and speculative cloning. */
    public void registerTaskRequest(String taskId, SubmitTaskRequest request) {
        taskIdentityStore.registerRequest(taskId, request);
    }

    /** Opens the sole issuance authority before planning. */
    public org.pangrova.connector.api.query.ConnectorQueryAuthority openQueryIssuance(String queryId) {
        return taskIdentityStore.openQuery(queryId);
    }

    /** Enters a query issuance operation and notifies listeners when it exits. */
    public QueryOperation enterQueryOperation(String queryId) {
        Runnable exited = taskIdentityStore.enterQueryOperation(queryId);
        try {
            return new QueryIssuanceOperation(() -> {
                exited.run();
                notifyQueryDrainProgress(queryId);
            });
        } catch (RuntimeException | Error failure) {
            exited.run();
            throw failure;
        }
    }

    /** Enters an already issued scope for a state transition, including terminal cleanup metadata. */
    public QueryOperation enterQueryMetadataOperation(String queryId) {
        Runnable exited = taskIdentityStore.enterMetadataOperation(queryId);
        try {
            return new QueryIssuanceOperation(() -> {
                exited.run();
                notifyQueryDrainProgress(queryId);
            });
        } catch (RuntimeException | Error failure) {
            exited.run();
            throw failure;
        }
    }

    private final java.util.concurrent.CopyOnWriteArrayList<java.util.function.Consumer<String>>
            queryDrainProgressListeners = new java.util.concurrent.CopyOnWriteArrayList<>();

    private void notifyQueryDrainProgress(String queryId) {
        completeRealtimeInitialWriteDrain(queryId);
        if (taskIdentityStore.queryOperationsDrained(queryId)) {
            queryDrainProgressListeners.forEach(listener -> listener.accept(queryId));
        }
    }

    /** Seals only the actual successful original realtime v1 Worker roster, not the parent lifetime. */
    @org.pangrova.common.api.annotation.Internal
    public RealtimeInitialWriteDrain sealRealtimeInitialWrite(String queryId, String taskId, String workerId) {
        var wait = taskIdentityStore.sealRealtimeInitialWrite(queryId, taskId,
                java.util.Objects.requireNonNull(workerId, "Original realtime write Worker"));
        wait.completion().whenComplete((ignored, failure) -> taskIdentityStore.forgetRealtimeInitialWriteDrain(
                queryId, wait));
        completeRealtimeInitialWriteDrain(queryId);
        return wait;
    }

    /** Seals only this optional CREATE control continuation, not ordinary task issuance. */
    @org.pangrova.common.api.annotation.Internal
    public void closeRealtimeInitialWrites() {
        for (var wait : taskIdentityStore.closeRealtimeInitialWrites()) {
            wait.completion.completeExceptionally(
                    new IllegalStateException("Original realtime CREATE continuation is closed"));
        }
    }

    /** Guards an already-settled continuation that sat in the original executor queue during shutdown. */
    @org.pangrova.common.api.annotation.Internal
    public void requireOpenRealtimeInitialWrites() {
        taskIdentityStore.requireOpenRealtimeInitialWrites();
    }

    private void completeRealtimeInitialWriteDrain(String queryId) {
        var wait = taskIdentityStore.settledRealtimeInitialWrite(queryId);
        // No continuation runs under the identity lock. The production caller schedules
        // its already-admitted control work outside this report/notification call stack.
        if (wait != null) wait.completion.complete(null);
    }

    /** Process-local wait, never durable proof or a new admission. */
    @org.pangrova.common.api.annotation.Internal
    public static final class RealtimeInitialWriteDrain {
        private final long deadlineEpochMs;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();

        RealtimeInitialWriteDrain(long deadlineEpochMs) {
            this.deadlineEpochMs = deadlineEpochMs;
        }

        public long deadlineEpochMs() {
            return deadlineEpochMs;
        }

        /** Releases the original wait on terminal query, deadline or rejected continuation. */
        public void abandon(Throwable failure) {
            completion.completeExceptionally(failure);
        }

        /** Only the tracker can confirm physical drain. */
        public CompletableFuture<Void> completion() {
            return completion.copy();
        }
    }

    /** Retains the listener's original host context until the actual query operations drain. */
    public void addQueryDrainProgressListener(java.util.function.Consumer<String> listener) {
        var callback = java.util.Objects.requireNonNull(listener);
        var host = ConnectorServiceLease.captureHostContext();
        // Connector-owned SDK permits may exit inside a private loader. A
        // Coordinator listener remains owned by its original registrant.
        queryDrainProgressListeners.add(queryId -> host.run(() -> callback.accept(queryId)));
    }

    /** Returns whether this exact report still owns a required publication or observer retry. */
    public boolean hasPendingReportPublication(org.pangrova.protocol.rest.task.TaskStatusReport report) {
        return taskIdentityStore.hasPendingPublication(report);
    }

    /** Registers the required publication before retaining a report's drain evidence. */
    public TaskReportPublication enterReportPublication(SubmitTaskRequest request,
            org.pangrova.protocol.rest.task.TaskStatusReport report, boolean resourceOnly) {
        // The publication exit owns the notification claim and still holds its query-operation lease.
        // Rechecking completed notifications here would block the very callback that completes them.
        return taskIdentityStore.enterReport(request, report, resourceOnly,
                () -> {
                    if (!publishExecutionDrain(report.taskId())) {
                        throw new IllegalStateException("Execution drain notification still has an active owner");
                    }
                },
                () -> notifyQueryDrainProgress(report.queryId()));
    }

    /** Installs the local attempt and target before the journal or Worker can observe this issuance. */
    public void prepareTaskDispatch(SubmitTaskRequest request, WorkerInfo worker) {
        var attempt = request.taskRequest().getAttempt();
        String taskId = attempt.getTaskId();
        String queryId = attempt.getQueryOrJobId();
        registerTask(queryId, taskId);
        try {
            registerTaskRequest(taskId, request);
            bindDispatchTarget(request, worker);
            markScheduled(queryId, taskId);
            assignWorker(taskId, worker.workerId());
            setDeadline(taskId, Instant.ofEpochMilli(request.taskRequest().getDeadlineEpochMs()));
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure,
                    () -> unregisterUndispatchedTask(queryId, taskId));
            throw failure;
        }
    }

    /** Encodes the exact frozen attempt and Worker endpoint without any discovery or journal read. */
    public TaskStateEvent issuanceFact(SubmitTaskRequest request, WorkerInfo worker) {
        var seal = CanonicalTaskAdmissionSeals.create(request.taskRequest());
        return issuanceFact(request, worker, seal, TaskPhysicalWriteInventory.projectNative(request.taskRequest()),
                managedSourceReads(request.taskRequest()));
    }

    /** The trusted format's original SDK allocation is recorded under the same durable task authority. */
    public TaskStateEvent issuanceFact(SubmitTaskRequest request, WorkerInfo worker,
            OriginalSdkWriteAdmission original) {
        var seal = CanonicalTaskAdmissionSeals.create(request.taskRequest());
        if (!request.equals(getTaskRequest(seal.getAttempt().getTaskId()))
                || !seal.getAttempt().getWorkerExecutionIdentity().equals(worker.workerExecutionIdentity().toProto())) {
            throw new IllegalStateException("SDK allocation requires the actual prepared Worker request");
        }
        return issuanceFact(request, worker, seal,
                TaskPhysicalWriteInventory.projectSdk(request.taskRequest(), seal, original.allocation()),
                TaskPhysicalWriteInventory.projectSdkReadRoots(request.taskRequest(), original,
                        managedSourceReads(request.taskRequest())));
    }

    private TaskStateEvent issuanceFact(SubmitTaskRequest request, WorkerInfo worker,
            TaskAdmissionSealRequest seal, PhysicalWriteIssuance physical,
            org.pangrova.query.api.journal.ManagedSourceReadSet reads) {
        var owner = seal.getAttempt().getExecutionOwner();
        var fact = taskIdentityStore.scheduledEvent(seal.getAttempt().getTaskId());
        var issuance = new TaskIssuance(worker.host(), worker.httpPort(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), seal.toByteArray(), physical,
                reads, canonicalDrainIdentity(request.taskRequest(), seal));
        return new TaskStateEvent(fact.context(), fact.queryId(), fact.taskId(), fact.workerId(),
                fact.state(), fact.stageId(), fact.reportSequence(), issuance);
    }

    static TaskIssuance.DrainIdentity canonicalDrainIdentity(org.pangrova.protocol.v2.TaskRequest request,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
        boolean remote = org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(request);
        return new TaskIssuance.DrainIdentity(
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), remote);
    }

    static org.pangrova.query.api.journal.ManagedSourceReadSet managedSourceReads(
            org.pangrova.protocol.v2.TaskRequest request) {
        var memberships =
                new java.util.TreeMap<String, org.pangrova.query.api.journal.ManagedSourceReadSet.Membership>();
        String tenant = request.getSecurity().getTenantId();
        for (var split : request.getSplitsList()) {
            if (split.hasFileDetail() && split.getFileDetail().hasLanceRealtimeHistory()) {
                addManagedSourceRead(memberships, org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                        split.getFileDetail().getLanceRealtimeHistory().getStage().getAcceptedBase(),
                        split.getCatalog()), tenant);
                continue;
            }
            if (!split.getFileDetail().hasScanPartition()
                    || !split.getFileDetail().getScanPartition().hasAcceptedSnapshot()) continue;
            var partition = split.getFileDetail().getScanPartition();
            var accepted = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.isCandidate(split)
                    ? org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireSelected(partition)
                            .snapshot()
                    : org.pangrova.protocol.source.SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(),
                            split.getCatalog());
            addManagedSourceRead(memberships, accepted, tenant);
        }
        // A direct Blob result has no file split. Its exact accepted version still
        // belongs to the issued task until the physical read owner drains.
        org.pangrova.protocol.catalog.RetainedBlobReadContract.directLeaf(request).ifPresent(read -> {
            var catalog = read.getSelection().getAcceptedSnapshot().getCatalog();
            var selected = org.pangrova.protocol.catalog.RetainedBlobReadContract.requireSelectedTask(
                    request, read.getDatasetManifestSha256(), catalog);
            addManagedSourceRead(memberships,
                    org.pangrova.protocol.catalog.RetainedBlobReadContract.requireSelection(selected), tenant);
        });
        // A Native APPEND/OVERWRITE writer opens its accepted base before producing its transaction.
        var write = request.getExecutionOptions().getWrite().getOutputBinding();
        if (write.hasLance() && write.getLance().hasBaseSnapshot()) {
            var lance = write.getLance();
            var base = lance.getBaseSnapshot();
            final org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted;
            if (base.getClosureProfileValue() == 2) {
                if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE
                        || !lance.hasOriginalInputAllocation() || !lance.hasOriginalInputTask()
                        || lance.hasOrdinaryFile()
                        || lance.getOperation()
                                != org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                        || lance.getExpectedReadVersion() != base.getVersion() || base.getVersion() == 0
                        || !lance.getDatasetUri().equals(base.getDatasetUri())
                        || !lance.getSchemaFenceSha256().equals(base.getPhysicalSchemaSha256())
                        || (lance.getOriginalInputAllocation().hasRetainedMedia()
                                && lance.getOriginalInputAllocation().hasRetainedFile())
                        || (lance.getOriginalInputAllocation().hasRetainedFile()
                                && !lance.getDatasetUri().startsWith("s3://"))) {
                    throw new IllegalArgumentException("Typed original write requires its exact supported APPEND base");
                }
                if (lance.getOriginalInputAllocation().hasRetainedFile()
                        || lance.getOriginalInputAllocation().hasRetainedMedia()) {
                    // The original singleton producer must retain its exact accepted source roots.
                    org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.require(request);
                }
                accepted = org.pangrova.protocol.source.SourceSnapshotCodec.decodeExtent(base, lance.getCatalog());
            } else {
                accepted = org.pangrova.protocol.source.SourceSnapshotCodec.decode(base, lance.getCatalog());
            }
            addManagedSourceRead(memberships, accepted, tenant);
            if (lance.getOriginalInputAllocation().hasRetainedFile()) {
                // The Worker opens this FILE in the original write task. Its physical drain must cover both roots.
                org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(
                        lance, request.getAttempt().getQueryOrJobId(), tenant);
                var source = lance.getOriginalInputAllocation().getRetainedFile().getSourceSnapshot();
                addManagedSourceRead(memberships,
                        org.pangrova.protocol.source.SourceSnapshotCodec.decode(source, source.getCatalog()), tenant);
            }
        }
        if (memberships.isEmpty()) return null;
        return new org.pangrova.query.api.journal.ManagedSourceReadSet(
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(request.getAttempt().toByteArray()),
                List.copyOf(memberships.values()));
    }

    private static void addManagedSourceRead(
            java.util.Map<String, org.pangrova.query.api.journal.ManagedSourceReadSet.Membership> memberships,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot reference, String tenant) {
        if (!tenant.equals(reference.tenant())) {
            throw new IllegalArgumentException("Managed source read differs from task tenant");
        }
        var membership = org.pangrova.query.api.journal.ManagedSourceReadSet.Membership.from(reference);
        var previous = memberships.putIfAbsent(membership.fingerprint(), membership);
        if (previous != null && !previous.equals(membership)) {
            throw new IllegalArgumentException("Task contains conflicting managed source read evidence");
        }
    }

    /** Combines the Worker sample with locally assigned attempts held until exact release. */
    public int placementLoad(WorkerInfo worker) {
        return taskIdentityStore.placementLoad(worker.workerExecutionIdentity(), worker.inFlightTaskCount());
    }

    /**
     * Exact locally retained memory grants; the heartbeat's available memory remains a separate
     * observation and may already reflect entered grants.
     */
    public OutstandingMemoryGrants outstandingMemoryGrants(WorkerInfo worker) {
        return taskIdentityStore.outstandingGrants(worker.workerExecutionIdentity());
    }

    /** The same immutable local grant observation supplies both bytes and the original prepared attempts. */
    public org.pangrova.coordinator.worker.PreparedWorkerGrants preparedWorkerGrants(WorkerInfo worker) {
        return taskIdentityStore.preparedGrants(worker.workerExecutionIdentity());
    }

    /** Original exact attempt still owns capacity, including after transport entry until actual drain. */
    public boolean retainsWorkerGrant(org.pangrova.coordinator.worker.PreparedWorkerGrants.Attempt witness) {
        return taskIdentityStore.retainsGrant(witness);
    }

    public record OutstandingMemoryGrants(long preparedBytes, long enteredBytes) {}

    /** Finds only issued direct result streams whose Worker domain has an exclusive successor. */
    public Set<UnavailableOutput> pendingOutputsOnSupersededWorkers(List<WorkerInfo> currentWorkers) {
        return taskIdentityStore.pendingOutputsOnSupersededWorkers(currentWorkers);
    }

    public record UnavailableOutput(String queryId, String host, int port) {}

    /** Captures the actual target before transport admission, never a later WorkerId lookup. */
    public void bindDispatchTarget(SubmitTaskRequest request, org.pangrova.coordinator.worker.WorkerInfo worker) {
        taskIdentityStore.bindTarget(request, worker);
    }

    /** Conservative entered boundary: a throw after this point still requires Worker seal/drain evidence. */
    public void enterTaskDispatch(SubmitTaskRequest request) { taskIdentityStore.enterDispatch(request); }

    /** True when the exact original transport was already acknowledged or physically drained. */
    public boolean originalDispatchAcknowledged(String taskId) {
        return taskIdentityStore.originalDispatchAcknowledged(taskId);
    }

    /** Resolves an unacknowledged original through the installed durable owner. */
    @Override
    public java.util.Optional<Boolean> resolveOriginalDispatch(SubmitTaskRequest request) {
        return taskIdentityStore.resolveOriginalDispatch(request);
    }

    /** Installs the sole durable resolver for original dispatch acknowledgement. */
    @Override
    public void installOriginalDispatchResolver(
            java.util.function.Function<SubmitTaskRequest, java.util.Optional<Boolean>> resolver) {
        taskIdentityStore.onOriginalDispatchResolver(resolver);
    }

    /** Reopens the exact retained task and enters transport without double placement grants. */
    public boolean beginOriginalDispatch(SubmitTaskRequest request, WorkerInfo worker) {
        String taskId = request.taskRequest().getAttempt().getTaskId();
        synchronized (drainRetirementLock) {
            if (taskIdentityStore.originalDispatchAcknowledged(taskId)) return false;
            var retained = getTaskRequest(taskId);
            if (retained == null) {
                prepareTaskDispatch(request, worker);
            } else if (!retained.equals(request)) {
                throw new IllegalStateException("Local original task differs from its durable request");
            }
            return taskIdentityStore.beginOriginalDispatch(request, worker);
        }
    }

    /** Only an exact positive acknowledgement settles transport admission, never stage output or physical exit. */
    public void finishOriginalDispatch(SubmitTaskRequest request, boolean acknowledged) {
        taskIdentityStore.finishOriginalDispatch(request, acknowledged);
        notifyQueryDrainProgress(request.taskRequest().getAttempt().getQueryOrJobId());
    }

    public List<IssuedTask> sealQueryIssuance(String queryId) { return taskIdentityStore.sealQuery(queryId); }

    /** Seals issuance and claims cleanup after local operations and issued tasks have drained. */
    public boolean tryClaimQueryCleanup(String queryId) {
        if (!taskIdentityStore.tryClaimQueryCleanup(queryId)) return false;
        requireRetainedTaskDrain(queryId);
        return true;
    }

    /** Requires exact physical drain receipts for every retained task. */
    public void requireQueryExecutionDrained(String queryId) {
        taskIdentityStore.requireQueryDrained(queryId);
        requireRetainedTaskDrain(queryId);
    }

    private void requireRetainedTaskDrain(String queryId) {
        var tasks = queryTasks.get(queryId);
        if (tasks != null) {
            for (String taskId : tasks.keySet()) {
                if (taskIdentityStore.executionDrainReceipt(taskId).isEmpty()) {
                    throw new IllegalStateException("Tracked task has no exact execution drain receipt: " + taskId);
                }
            }
        }
    }

    /** Called only after all dependent query owners have actually cleaned up. */
    public void retireQueryIssuance(String queryId) {
        synchronized (drainRetirementLock) {
            // Query retirement compacts every retained request. It must not
            // interleave with a loser cleanup that has read one of those requests.
            taskIdentityStore.retireQuery(queryId);
            var removed = queryTasks.remove(queryId);
            if (removed != null) {
                removed.keySet().forEach(taskId -> {
                    taskWorkerAssignment.remove(taskId);
                    timingTracker.clearTaskTracking(taskId);
                });
            }
            workerQueryIndex.values().forEach(index -> index.remove(queryId));
            queryRetirementListeners.forEach(listener -> listener.accept(queryId));
        }
    }

    private final java.util.concurrent.CopyOnWriteArrayList<java.util.function.Consumer<String>>
            queryRetirementListeners = new java.util.concurrent.CopyOnWriteArrayList<>();

    /** Runs only after issuance retirement verified every entered execution had drained. */
    public void addQueryRetirementListener(java.util.function.Consumer<String> listener) {
        queryRetirementListeners.add(java.util.Objects.requireNonNull(listener));
    }

    public boolean supersedesResultNotice(org.pangrova.protocol.rest.task.TaskStatusReport report) {
        return taskIdentityStore.supersedesResultNotice(report);
    }

    /** Reacknowledges only an already validated exact exit receipt, never outputs or a new winner. */
    public boolean acknowledgesExecutionDrain(org.pangrova.protocol.rest.task.TaskStatusReport report) {
        return taskIdentityStore.acknowledgesDrain(report);
    }

    /** Reacknowledges completed report work without claiming the execution has drained. */
    public boolean acknowledgesReportPublication(org.pangrova.protocol.rest.task.TaskStatusReport report) {
        return taskIdentityStore.acknowledgesPublication(report);
    }

    /** A completed exact FINISHED publication must precede durable artifact task retirement. */
    public boolean finishedPublicationComplete(org.pangrova.protocol.v2.TaskReport receipt) {
        return taskIdentityStore.finishedPublicationComplete(receipt);
    }

    public record IssuedTask(SubmitTaskRequest request, org.pangrova.coordinator.worker.WorkerInfo worker,
                            java.util.Optional<org.pangrova.protocol.v2.TaskReport> drainReceipt) {}

    /** Removes a prepared request only when it is still the exact registered request. */
    public boolean unregisterTaskRequest(String taskId, SubmitTaskRequest request) {
        return taskIdentityStore.removeRequest(taskId, request);
    }

    /** Registers the only attempt identity authorized to report for a task ID. */
    public void registerTaskAttempt(String taskId, TaskAttemptDescriptor attempt) {
        taskIdentityStore.registerAttempt(taskId, attempt);
    }

    /** Returns the expected status-report attempt, or null for an unknown task identity. */
    public TaskAttemptDescriptor getTaskAttempt(String taskId) {
        return taskIdentityStore.attempt(taskId);
    }

    /** Returns the original issued request, or null if unavailable. */
    public SubmitTaskRequest getTaskRequest(String taskId) {
        return taskIdentityStore.request(taskId);
    }

    /** Exact retained issued requests for one original query scope; no second task index. */
    public List<SubmitTaskRequest> getQueryTaskRequests(String queryId) {
        return taskIdentityStore.queryRequests(queryId);
    }

    /** Returns the original issued scheduled fact, preserving event identity and producer time on retry. */
    public org.pangrova.query.api.journal.TaskStateEvent scheduledJournalEvent(String taskId) {
        return taskIdentityStore.scheduledEvent(taskId);
    }

    /** Retains exact task drain evidence and signals progress after required report publication. */
    public void recordExecutionDrain(SubmitTaskRequest request, org.pangrova.protocol.v2.TaskReport report) {
        taskIdentityStore.recordExecutionDrain(request, report);
        var attempt = report.getAttempt();
        if (taskIdentityStore.drainNotificationReady(attempt.getTaskId())
                && publishExecutionDrain(attempt.getTaskId())) {
            // Cancel responses own their notification even outside a report publication.
            notifyQueryDrainProgress(attempt.getQueryOrJobId());
        }
    }

    private final TaskExecutionDrainNotifications executionDrainListeners = new TaskExecutionDrainNotifications();

    private boolean publishExecutionDrain(String taskId) {
        var receipt = taskIdentityStore.claimDrainNotification(taskId);
        if (receipt == null) return taskIdentityStore.drainNotificationCompleted(taskId);
        boolean completed = false;
        try {
            executionDrainListeners.publish(receipt);
            completed = true;
            return true;
        } finally {
            taskIdentityStore.finishDrainNotification(receipt, completed);
        }
    }

    /** Replays the exact retained observer fact, never another remote cancellation. */
    public boolean retryRetainedExecutionDrain(String taskId, String queryId) {
        var receipt = taskIdentityStore.executionDrainReceipt(taskId)
                .filter(value -> value.getAttempt().getQueryOrJobId().equals(queryId));
        if (receipt.isEmpty()) return false;
        // Normal report publication owns its notification until it exits. Do
        // not bypass its ordering by retrying a direct cancellation concurrently.
        if (!taskIdentityStore.drainNotificationReady(taskId)) return false;
        boolean pending = !taskIdentityStore.drainNotificationCompleted(taskId);
        if (!publishExecutionDrain(taskId)) return false;
        if (pending) notifyQueryDrainProgress(queryId);
        return true;
    }

    /**
     * Registers an observer of exact retained drain evidence. Observers must tolerate exact-fact replay:
     * rejection by any observer retries the whole fanout, including observers that already succeeded.
     */
    private volatile java.util.function.BiConsumer<SubmitTaskRequest,org.pangrova.protocol.rest.task.TaskStatusReport> paimonDeleteWinner;

    @org.pangrova.common.api.annotation.Internal
    public synchronized void bindOriginalPaimonDeleteWinner(
            java.util.function.BiConsumer<SubmitTaskRequest,org.pangrova.protocol.rest.task.TaskStatusReport> original) {
        if (paimonDeleteWinner!=null) throw new IllegalStateException("Original Paimon winner is already bound");
        paimonDeleteWinner=java.util.Objects.requireNonNull(original);
    }

    /** After original writer election and receipt validation, before a synchronous DAG callback may publish REDO. */
    @org.pangrova.common.api.annotation.Internal
    public void completeOriginalPaimonDelete(SubmitTaskRequest expected,org.pangrova.protocol.rest.task.TaskStatusReport report) {
        if (expected==null || !org.pangrova.protocol.catalog.PaimonMutationTaskContract.candidate(expected.taskRequest())) return;
        var finish=paimonDeleteWinner;
        if (finish!=null) finish.accept(expected,report);
    }

    @org.pangrova.common.api.annotation.Internal
    public org.pangrova.protocol.rest.task.TaskStatusReport requireOriginalPaimonDeleteResult(
            SubmitTaskRequest request,org.pangrova.protocol.rest.task.TaskStatusReport report) {
        return taskIdentityStore.originalPaimonDelete(request,report);
    }

    public void addExecutionDrainListener(java.util.function.Consumer<org.pangrova.protocol.v2.TaskReport> listener) {
        executionDrainListeners.add(java.util.Objects.requireNonNull(listener));
    }

    public java.util.Optional<org.pangrova.protocol.v2.TaskReport> executionDrainReceipt(String taskId) {
        return taskIdentityStore.executionDrainReceipt(taskId);
    }

    public CompletableFuture<Void> awaitTaskCompletion(String queryId, String taskId) {
        return getStateMachine(queryId, taskId).completionSignal();
    }

    private void completeTaskFutureIfTerminal(String taskId, TaskStateMachine sm) {
        TaskLogicalCompletion.complete(taskId, sm, timingTracker);
    }

    // --- Internal helpers ---

    private boolean isNonTerminal(String queryId, String taskId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null) {
            return false;
        }
        TaskStateMachine sm = tasks.get(taskId);
        return sm != null && !sm.isTerminal();
    }

    private boolean hasActiveTaskOnWorker(ConcurrentHashMap<String, TaskStateMachine> tasks,
                                          String workerId) {
        for (Map.Entry<String, TaskStateMachine> taskEntry : tasks.entrySet()) {
            String assignedWorker = taskWorkerAssignment.get(taskEntry.getKey());
            if (workerId.equals(assignedWorker) && !taskEntry.getValue().isTerminal()) {
                return true;
            }
        }
        return false;
    }

    private TaskStateMachine getStateMachine(String queryId, String taskId) {
        ConcurrentHashMap<String, TaskStateMachine> tasks = queryTasks.get(queryId);
        if (tasks == null) {
            throw new IllegalArgumentException("Unknown queryId: " + queryId);
        }
        TaskStateMachine sm = tasks.get(taskId);
        if (sm == null) {
            throw new IllegalArgumentException(
                    "Unknown taskId: " + taskId + " for queryId: " + queryId);
        }
        return sm;
    }

}
