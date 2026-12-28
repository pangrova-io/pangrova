package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.OriginalResultIssuanceGate;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.OriginalAdaptiveComputeIssuanceGate;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.common.api.annotation.Internal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/** The single registration/control-binding/HTTP dispatch boundary for ordinary and durable leaf partitions. */
@Internal
public final class StagePartitionDispatcher {
    private final TaskDispatcher dispatcher;
    private final DispatchCanceller canceller;
    private final UnaryOperator<SubmitTaskRequest> accessBinder;
    private final Consumer<List<TaskStateEvent>> recordIssuances;

    public StagePartitionDispatcher(TaskDispatcher dispatcher, DispatchCanceller canceller,
            UnaryOperator<SubmitTaskRequest> accessBinder) {
        this(dispatcher, canceller, accessBinder, null);
    }

    /** Shares the task journal with the DAG owner and its Worker reports. */
    public StagePartitionDispatcher(TaskDispatcher dispatcher, DispatchCanceller canceller,
            UnaryOperator<SubmitTaskRequest> accessBinder, Consumer<List<TaskStateEvent>> recordIssuances) {
        this.dispatcher = java.util.Objects.requireNonNull(dispatcher, "dispatcher");
        this.canceller = java.util.Objects.requireNonNull(canceller, "canceller");
        this.accessBinder = java.util.Objects.requireNonNull(accessBinder, "accessBinder");
        this.recordIssuances = recordIssuances;
    }

    /** Returns the actual bound request and HTTP acknowledgement; no result or owner is synthesized. */
    public Issued dispatch(SubmitTaskRequest request, WorkerInfo worker) {
        return dispatchCohort(List.of(new Candidate(request, worker))).get(0);
    }

    /** A server-owned read acquires its durable lease after exact issuance is entered but before network send. */
    public Issued dispatch(SubmitTaskRequest request, WorkerInfo worker,
            Consumer<SubmitTaskRequest> beforeSend) {
        return dispatchCohort(List.of(new Candidate(request, worker)), beforeSend).get(0);
    }

    /** Freezes and durably records a bounded cohort before any Worker receives a request. */
    public List<Issued> dispatchCohort(List<Candidate> candidates) {
        return dispatchCohort(candidates, ignored -> { });
    }

    /**
     * Only a trusted SDK format may allocate the actual frozen request. The ordinary durable journal
     * is mandatory and must complete before transport entry. This is not a public task-selection route.
     */
    public Issued dispatchSdkWrite(SubmitTaskRequest request, WorkerInfo worker,
            Function<SubmitTaskRequest, OriginalSdkWriteAdmission> allocate) {
        return dispatchSdkWriteCohort(List.of(new Candidate(request, worker)), allocate).get(0);
    }

    /** Journal every allocation for one ordinary write window together, before its first network send. */
    public List<Issued> dispatchSdkWriteCohort(List<Candidate> candidates,
            Function<SubmitTaskRequest, OriginalSdkWriteAdmission> allocate) {
        java.util.Objects.requireNonNull(allocate, "allocate");
        if (recordIssuances == null) {
            throw new IllegalStateException("SDK write dispatch requires the durable task journal");
        }
        return dispatchCohort(candidates, ignored -> { }, candidate -> canceller.issuanceFact(
                candidate.request(), candidate.worker(), java.util.Objects.requireNonNull(
                        allocate.apply(candidate.request()), "Original SDK allocation is missing")));
    }

    /** Attaches existing task-local control after durable issuance and before the first network call for each task. */
    public List<Issued> dispatchCohort(List<Candidate> candidates, Consumer<SubmitTaskRequest> beforeSend) {
        return dispatchCohort(candidates, beforeSend,
                candidate -> canceller.issuanceFact(candidate.request(), candidate.worker()));
    }

    /** Uses the original source-free result's exact recovery journal before the same Worker transport send. */
    public List<Issued> dispatchRecoveredResult(List<Candidate> candidates, OriginalResultIssuanceGate gate,
            Runnable onCommitted) {
        java.util.Objects.requireNonNull(gate, "gate");
        if (candidates.size() > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH) {
            throw new IllegalArgumentException("Recovered issuance exceeds its cohort bound");
        }
        var stamped = candidates.stream().map(this::bindDestination).toList();
        gate.reserveReadIntent(stamped.stream().map(Candidate::request).toList());
        return dispatchCohort(stamped, ignored -> { }, candidate -> {
            gate.requireBoundResult(candidate.request());
            return canceller.issuanceFact(candidate.request(), candidate.worker());
        }, events -> {
            gate.record(events);
            onCommitted.run();
        }, this::prepareStamped);
    }

    /** Commits only the selected original COMPUTE cohort before entering the same Worker transport. */
    public List<Issued> dispatchRecoveredAdaptiveCompute(List<Candidate> candidates,
            OriginalAdaptiveComputeIssuanceGate gate, Runnable onCommitted) {
        java.util.Objects.requireNonNull(gate, "adaptive compute gate");
        java.util.Objects.requireNonNull(onCommitted, "committed callback");
        gate.requireCount(candidates.size());
        var stamped = candidates.stream().map(this::bindDestination).toList();
        gate.reserveGrantScope(stamped.stream().map(Candidate::request).toList());
        return dispatchCohort(stamped, ignored -> { }, candidate ->
                canceller.issuanceFact(candidate.request(), candidate.worker()), events -> {
                    gate.record(events);
                    onCommitted.run();
                }, candidate -> {
                    var bound = bindStamped(candidate);
                    gate.requireBoundRequest(candidate.request(), bound.request());
                    canceller.prepareTaskDispatch(bound.request(), bound.worker());
                    return bound;
                });
    }

    private List<Issued> dispatchCohort(List<Candidate> candidates, Consumer<SubmitTaskRequest> beforeSend,
            Function<Candidate, TaskStateEvent> issuance) {
        return dispatchCohort(candidates, beforeSend, issuance, recordIssuances);
    }

    private List<Issued> dispatchCohort(List<Candidate> candidates, Consumer<SubmitTaskRequest> beforeSend,
            Function<Candidate, TaskStateEvent> issuance, Consumer<List<TaskStateEvent>> journal) {
        return dispatchCohort(candidates, beforeSend, issuance, journal, this::prepare);
    }

    private List<Issued> dispatchCohort(List<Candidate> candidates, Consumer<SubmitTaskRequest> beforeSend,
            Function<Candidate, TaskStateEvent> issuance, Consumer<List<TaskStateEvent>> journal,
            Function<Candidate, Candidate> preparer) {
        java.util.Objects.requireNonNull(beforeSend, "beforeSend");
        if (candidates.size() > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH) {
            throw new IllegalArgumentException("Task issuance cohort exceeds its bound");
        }
        var cohort = List.copyOf(candidates);
        List<Candidate> bound = new ArrayList<>(cohort.size());
        try {
            for (var candidate : cohort) bound.add(preparer.apply(candidate));
            if (journal != null && !bound.isEmpty()) {
                journal.accept(QueryStateJournal.requireTaskIssuanceCohort(bound.stream().map(issuance).toList()));
            }
        } catch (RuntimeException | Error failure) {
            for (var candidate : bound) {
                try {
                    canceller.discardPreparedTask(candidate.request());
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
        return sendCohort(bound, beforeSend);
    }

    private List<Issued> sendCohort(List<Candidate> bound, Consumer<SubmitTaskRequest> beforeSend) {
        // A journal write or the first task-local registration can outlive a different task's lease.
        // Check the entire window before the first send without shortening individual ACK deadlines.
        long firstSendBy = bound.stream().mapToLong(candidate -> candidate.request().taskRequest()
                .getDeadlineEpochMs()).min().orElse(Long.MAX_VALUE);
        var stopped = new AtomicReference<Throwable>();
        var issued = new ArrayList<Issued>(bound.size());
        for (var candidate : bound) {
            var task = send(candidate, beforeSend, firstSendBy, stopped);
            issued.add(task);
            // Sends may overlap. A known failure closes admission for the unsent suffix without
            // waiting for unrelated acknowledgements or retiring any journaled attempt.
            task.acknowledgement().whenComplete((ignored, failure) -> {
                if (failure != null) stopped.compareAndSet(null, failure);
            });
            firstSendBy = Long.MAX_VALUE;
        }
        return List.copyOf(issued);
    }

    public record Candidate(SubmitTaskRequest request, WorkerInfo worker) { }

    private Candidate prepare(Candidate candidate) {
        return prepareStamped(bindDestination(candidate));
    }

    private Candidate bindDestination(Candidate candidate) {
        var stamped = dispatcher.bindControlIdentity(dispatcher.bindWorkerIdentity(
                candidate.request(), candidate.worker()));
        requirePreservedAttempt(candidate.request(), stamped);
        return new Candidate(stamped, candidate.worker());
    }

    private Candidate prepareStamped(Candidate candidate) {
        var bound = bindStamped(candidate);
        canceller.prepareTaskDispatch(bound.request(), bound.worker());
        return bound;
    }

    private Candidate bindStamped(Candidate candidate) {
        var request = candidate.request();
        var bound = dispatcher.bindSourceInput(accessBinder.apply(request));
        requirePreservedAttempt(request, bound);
        remainingMillis(bound);
        return new Candidate(bound, candidate.worker());
    }

    private Issued send(Candidate candidate, Consumer<SubmitTaskRequest> beforeSend,
            long firstSendBy, AtomicReference<Throwable> stopped) {
        var bound = candidate.request();
        var worker = candidate.worker();
        try {
            requireCohortOpen(firstSendBy, stopped.get());
            remainingMillis(bound);
            canceller.enterTaskDispatch(bound);
            beforeSend.accept(bound);
            requireCohortOpen(firstSendBy, stopped.get());
            long remaining = remainingMillis(bound);
            var response = dispatcher.dispatchBoundAsync(bound, worker)
                    .orTimeout(remaining, java.util.concurrent.TimeUnit.MILLISECONDS);
            var acknowledged = response.thenApply(result -> {
                if (result == null || !bound.taskRequest().getAttempt().getTaskId().equals(result.taskId())) {
                    throw new IllegalStateException("Worker acknowledgement changed the actual issued task identity");
                }
                canceller.registerDispatchedTask(bound.taskRequest().getAttempt().getQueryOrJobId(),
                        result, worker.workerId());
                return result;
            });
            return new Issued(bound, acknowledged);
        } catch (RuntimeException failure) {
            // dispatchAsync may already have sent bytes before throwing. Keep
            // the exact issued identity and surface the actual failure through
            // the same acknowledgement lifecycle; cancellation must seal it.
            return new Issued(bound, CompletableFuture.failedFuture(failure));
        }
    }

    private static void requireCohortOpen(long firstSendBy, Throwable failure) {
        if (failure != null) throw new IllegalStateException("Earlier task dispatch failed in this cohort", failure);
        if (System.currentTimeMillis() >= firstSendBy) {
            throw new IllegalStateException("Task cohort deadline expired before first HTTP dispatch");
        }
    }

    private static long remainingMillis(SubmitTaskRequest request) {
        long remaining = Math.subtractExact(request.taskRequest().getDeadlineEpochMs(), System.currentTimeMillis());
        if (remaining <= 0) {
            throw new IllegalStateException("Actual task deadline expired before HTTP dispatch");
        }
        return remaining;
    }

    /** Each prepared attempt retains its own outcome, including failures that prevented transport entry. */
    public record Issued(SubmitTaskRequest request, CompletableFuture<DispatchResult> acknowledgement) {}

    private static void requirePreservedAttempt(SubmitTaskRequest request, SubmitTaskRequest bound) {
        var original = request.taskRequest().getAttempt();
        var actual = bound.taskRequest().getAttempt();
        if (!original.toBuilder().clearExecutionOwner().clearControlEpoch().clearWorkerExecutionIdentity().build()
                .equals(actual.toBuilder().clearExecutionOwner().clearControlEpoch()
                        .clearWorkerExecutionIdentity().build())
                || original.hasWorkerExecutionIdentity()
                    && !original.getWorkerExecutionIdentity().equals(actual.getWorkerExecutionIdentity())
                || original.hasExecutionOwner() && !original.getExecutionOwner().equals(actual.getExecutionOwner())
                || original.getControlEpoch() > 0 && original.getControlEpoch() != actual.getControlEpoch()) {
            throw new IllegalStateException("Control or access binding changed the issued partition identity");
        }
    }
}
