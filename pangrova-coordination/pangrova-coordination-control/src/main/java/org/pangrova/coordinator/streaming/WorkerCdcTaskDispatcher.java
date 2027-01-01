package org.pangrova.coordinator.streaming;

import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.TaskMemoryGrant;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;
import org.pangrova.coordinator.worker.WorkerInfo;
import java.util.function.Consumer;

/** Real Coordinator transport adapter for one planned CDC task. */
public final class WorkerCdcTaskDispatcher implements CdcTaskDispatchPort {

    private final TaskDispatcher dispatcher;
    private final WorkerSelector selector;
    private final CoordinatorTaskTracker tracker;
    private final Consumer<List<TaskStateEvent>> recordIssuances;
    private final Function<TaskRequest, Optional<OriginalSdkWriteAdmission>> originalWrites;
    private final Predicate<TaskRequest> qualifiedCdc;
    private final long originalSpoolCeiling;
    private final boolean managedAppend;

    /** Managed CDC gets its exact spill and object I/O grants from the selected Worker. */
    public static WorkerCdcTaskDispatcher managed(TaskDispatcher dispatcher, WorkerSelector selector,
            CoordinatorTaskTracker tracker, Consumer<List<TaskStateEvent>> recordIssuances) {
        return new WorkerCdcTaskDispatcher(dispatcher, selector, tracker, recordIssuances,
                request -> Optional.empty(), request -> false, Long.MAX_VALUE, true);
    }

    /** Uses the shared execution journal to fence CDC issuance before the Worker can start. */
    public WorkerCdcTaskDispatcher(
            TaskDispatcher dispatcher,
            WorkerSelector selector,
            CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> recordIssuances) {
        this(dispatcher, selector, tracker, recordIssuances, request -> Optional.empty());
    }

    /** Install only the existing deployment's format-owned original CDC write role. */
    public WorkerCdcTaskDispatcher(TaskDispatcher dispatcher, WorkerSelector selector, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> recordIssuances,
            Function<TaskRequest, Optional<OriginalSdkWriteAdmission>> originalWrites) {
        this(dispatcher, selector, tracker, recordIssuances, originalWrites, request -> false, 0);
    }

    /** The explicitly installed original role borrows only the actual selected Worker's existing resource grant. */
    public WorkerCdcTaskDispatcher(TaskDispatcher dispatcher, WorkerSelector selector, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> recordIssuances,
            Function<TaskRequest, Optional<OriginalSdkWriteAdmission>> originalWrites,
            Predicate<TaskRequest> qualifiedCdc, long originalSpoolCeiling) {
        this(dispatcher, selector, tracker, recordIssuances, originalWrites, qualifiedCdc, originalSpoolCeiling, false);
    }

    private WorkerCdcTaskDispatcher(TaskDispatcher dispatcher, WorkerSelector selector, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> recordIssuances,
            Function<TaskRequest, Optional<OriginalSdkWriteAdmission>> originalWrites,
            Predicate<TaskRequest> qualifiedCdc, long originalSpoolCeiling, boolean managedAppend) {
        this.managedAppend = managedAppend;
        this.qualifiedCdc = Objects.requireNonNull(qualifiedCdc);
        if (originalSpoolCeiling < 0) throw new IllegalArgumentException("Invalid original CDC spool ceiling");
        this.originalSpoolCeiling = originalSpoolCeiling;
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.selector = Objects.requireNonNull(selector, "selector");
        this.tracker = Objects.requireNonNull(tracker, "tracker");
        this.recordIssuances = Objects.requireNonNull(recordIssuances, "recordIssuances");
        this.originalWrites = Objects.requireNonNull(originalWrites, "originalWrites");
    }

    private SubmitTaskRequest originalResources(SubmitTaskRequest submitted, WorkerInfo worker) {
        var original = submitted.taskRequest().getResourceGrant();
        var actual = selector.computeResourceLimit(1, 1, worker);
        long available = Math.addExact(actual.getNativeMemoryBytes(), actual.getJvmHeapBytes());
        long nativeBytes = Math.min(original.getNativeMemoryBytes(), available / 2);
        long jvmBytes = Math.min(original.getJvmHeapBytes(), available - nativeBytes);
        long spill = Math.min(originalSpoolCeiling, actual.getSpillBytes());
        long writes = Math.min(spill, actual.getObjectStoreWriteBytes());
        int cpu = Math.min(original.getCpuSlots(), actual.getCpuSlots());
        if (cpu <= 0 || nativeBytes <= 0 || jvmBytes <= 0 || spill <= 0 || writes <= 0
                || actual.getObjectStoreReadBytes() <= 0) {
            throw new IllegalStateException("Selected Worker lacks the original qualified CDC task grant");
        }
        var grant = original.toBuilder().setCpuSlots(cpu).setNativeMemoryBytes(nativeBytes).setJvmHeapBytes(jvmBytes)
                .setSpillBytes(spill).setObjectStoreReadBytes(actual.getObjectStoreReadBytes())
                .setObjectStoreWriteBytes(writes);
        return submitted.withBoundTask(submitted.taskRequest().toBuilder().setResourceGrant(grant).build());
    }

    /** Observe live tenant capacity before allocating a publication. Each actual placement rechecks it. */
    public int eligibleWorkers(String tenantId, StageResourceGrant fixedGrant) {
        return selector.eligibleCdcWorkers(tenantId, TaskMemoryGrant.totalBytes(fixedGrant));
    }

    @Override
    public void dispatch(TaskRequest request) {
        if (managedAppend) throw new IllegalStateException("Managed CDC requires a sealed task authorization");
        issue(request, Optional.empty());
    }

    /** Pin the final bound original before any durable task window or send. */
    public void dispatchManaged(TaskRequest request, Consumer<TaskRequest> prepare) {
        if (!managedAppend) throw new IllegalStateException("Missing managed CDC owner");
        issue(request, Optional.of(prepare));
    }

    private void issue(TaskRequest request, Optional<Consumer<TaskRequest>> prepare) {
        Objects.requireNonNull(request, "request");
        String queryId = request.getAttempt().getQueryOrJobId();
        String taskId = request.getAttempt().getTaskId();
        // The original SDK path sizes a new grant on its selected Worker. All other
        // CDC tasks must fit the existing reservation, including serialized output.
        boolean qualified = qualifiedCdc.test(request);
        long fixedBytes = qualified ? 0L : TaskMemoryGrant.totalBytes(request.getResourceGrant());
        var worker = selector.selectForCdc(request.getSecurity().getTenantId(), fixedBytes);
        var submitted = dispatcher.bindControlIdentity(
                dispatcher.bindWorkerIdentity(SubmitTaskRequest.from(request), worker));
        if (qualified || managedAppend) submitted = originalResources(submitted, worker);
        org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(submitted.taskRequest());
        var issuedOwner = submitted.taskRequest().getAttempt().getExecutionOwner();
        if (!issuedOwner.equals(request.getAttempt().getExecutionOwner())) {
            throw new IllegalStateException("CDC request changed its execution owner while binding the Worker");
        }
        tracker.prepareTaskDispatch(submitted, worker);
        try {
            var allocation = Objects.requireNonNull(originalWrites.apply(submitted.taskRequest()));
            if (qualified && allocation.isEmpty()) {
                throw new IllegalStateException("Qualified original CDC allocation is unavailable");
            }
            var fact = allocation.isPresent()
                    ? tracker.issuanceFact(submitted, worker, allocation.orElseThrow())
                    : tracker.issuanceFact(submitted, worker);
            if (prepare.isPresent()) prepare.orElseThrow().accept(submitted.taskRequest());
            recordIssuances.accept(List.of(fact));
            tracker.enterTaskDispatch(submitted);
        } catch (RuntimeException | Error failure) {
            try {
                tracker.unregisterUndispatchedTask(queryId, taskId);
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        var acknowledged = dispatcher.dispatchBound(submitted, worker);
        if (acknowledged == null || !taskId.equals(acknowledged.taskId())) {
            throw new IllegalStateException("Worker acknowledgement changed the issued CDC task identity");
        }
    }
}
