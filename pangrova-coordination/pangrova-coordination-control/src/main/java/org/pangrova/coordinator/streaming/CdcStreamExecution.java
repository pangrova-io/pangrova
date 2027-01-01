package org.pangrova.coordinator.streaming;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.coordinator.query.task.ManagedWriteJournal;
import org.pangrova.coordinator.query.task.report.CdcEventTimeReceipts;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Executes one planned CDC batch through dispatch, terminal reports, journaled
 * publication, and post-publication offset acknowledgement.
 */
public final class CdcStreamExecution {

    // A stream may occupy at most two independently granted Worker tasks. Do not
    // multiply the Coordinator's per-stream admission by the full plan page.
    private static final int MAX_IN_FLIGHT_APPEND_TASKS = 2;

    private final CdcTaskDispatchPort dispatcher;
    private final CdcTaskCompletionRegistry completions;
    private final Completion completion;
    private final boolean retainJoined;
    private final Duration taskTimeout;
    private final Optional<CdcWatermarkPolicy> enrollment;
    private final LongSupplier currentMillis;

    @FunctionalInterface
    private interface Completion {
        void commit(CdcTaskPlanner.CdcTaskPlan plan, WriteCommitEntry intent,
                List<CdcPreparedExecution.JoinedTask> joinedTasks);
    }

    /** Return the managed proposal that published this exact joined Worker execution. */
    @FunctionalInterface
    public interface ManagedPublication {
        ManagedWriteJournal.Prepared publish(CdcPreparedExecution execution);
    }

    /** The managed table owner atomically advances both the head and stream progress. */
    public CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            ManagedPublication publication, CdcWriteCommitCoordinator.OffsetAcker offsetAcker,
            Duration taskTimeout, Optional<CdcWatermarkPolicy> enrollment) {
        this(dispatcher, completions, taskTimeout, enrollment, System::currentTimeMillis, true,
                (plan, intent, joinedTasks) -> {
                    plan.requireCommittedSource(intent.cdcSource());
                    var published = publication.publish(new CdcPreparedExecution(intent, joinedTasks));
                    published.requireCommit(intent.commitContext());
                    published.requireCommitted();
                    offsetAcker.acknowledge(intent.cdcSource(), intent.commitFingerprint());
                });
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(offsetAcker, "offsetAcker");
    }


    /** Creates one bounded execution with explicit publish and offset-ack ports. */
    public CdcStreamExecution(
            CdcTaskDispatchPort dispatcher,
            CdcTaskCompletionRegistry completions,
            WriteCommitJournal journal,
            CdcWriteCommitCoordinator.Publisher publisher,
            CdcWriteCommitCoordinator.OffsetAcker offsetAcker,
            Duration taskTimeout, Optional<CdcWatermarkPolicy> enrollment) {
        this(dispatcher, completions, journal, publisher, offsetAcker, taskTimeout, enrollment,
                System::currentTimeMillis);
    }

    /** Production distributed execution retains its exact original durable Worker cohort. */
    public CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            WriteCommitJournal journal, CdcWriteCommitCoordinator.Publisher publisher,
            CdcWriteCommitCoordinator.OffsetAcker offsetAcker, Duration taskTimeout,
            Optional<CdcWatermarkPolicy> enrollment, Consumer<CdcPreparedExecution> preparedRecorder) {
        this(dispatcher, completions, journal, publisher, offsetAcker, taskTimeout, enrollment,
                System::currentTimeMillis, Optional.of(preparedRecorder));
    }

    CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            WriteCommitJournal journal, CdcWriteCommitCoordinator.Publisher publisher,
            CdcWriteCommitCoordinator.OffsetAcker offsetAcker, Duration taskTimeout,
            Optional<CdcWatermarkPolicy> enrollment, LongSupplier currentMillis) {
        this(dispatcher, completions, journal, publisher, offsetAcker, taskTimeout, enrollment,
                currentMillis, Optional.empty());
    }

    private CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            WriteCommitJournal journal, CdcWriteCommitCoordinator.Publisher publisher,
            CdcWriteCommitCoordinator.OffsetAcker offsetAcker, Duration taskTimeout,
            Optional<CdcWatermarkPolicy> enrollment, LongSupplier currentMillis,
            Optional<Consumer<CdcPreparedExecution>> preparedRecorder) {
        this(dispatcher, completions, taskTimeout, enrollment, currentMillis, preparedRecorder.isPresent(),
                (plan, intent, joinedTasks) ->
                    new CdcWriteCommitCoordinator(journal,
                            admitted -> {
                                preparedRecorder.ifPresent(recorder ->
                                        recorder.accept(new CdcPreparedExecution(admitted, joinedTasks)));
                                publisher.publish(admitted);
                            },
                            (actualSource, fingerprint) -> {
                                plan.requireCommittedSource(actualSource);
                                offsetAcker.acknowledge(actualSource, fingerprint);
                            })
                            .commit(intent));
        Objects.requireNonNull(journal, "journal");
        Objects.requireNonNull(publisher, "publisher");
        Objects.requireNonNull(offsetAcker, "offsetAcker");
    }

    private CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            Duration taskTimeout, Optional<CdcWatermarkPolicy> enrollment, LongSupplier currentMillis,
            boolean retainJoined, Completion completion) {
        this.completion = completion;
        this.retainJoined = retainJoined;
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.completions = Objects.requireNonNull(completions, "completions");
        if (taskTimeout == null || taskTimeout.isNegative() || taskTimeout.isZero()) {
            throw new IllegalArgumentException("CDC task timeout must be positive");
        }
        this.taskTimeout = taskTimeout;
        this.enrollment = Objects.requireNonNull(enrollment, "watermark enrollment");
        this.currentMillis = Objects.requireNonNull(currentMillis, "current time");
    }

    /** Executes every planned task and commits exactly one durable CDC intent. */
    public WriteCommitEntry execute(
            CdcTaskPlanner.CdcTaskPlan plan,
            CdcWriteAuthority.CdcWritePlan writePlan,
            StreamState stream,
            ConnectorSession session,
            long baseSnapshotId,
            long timestampMs,
            String ownerId,
            String ownerIncarnation,
            long executionFencingToken,
            Supplier<CdcSourceInventory> postStagingInventory) {
        if (plan.tasks().isEmpty()) {
            throw new IllegalArgumentException("CDC execution has no planned tasks");
        }
        plan.sourceIdentity(stream); // Verify the exact original stream before dispatch.
        List<byte[]> fragments = new ArrayList<>();
        var eventTimes = new ArrayList<RangeEvidence>();
        boolean append = "INSERT".equals(writePlan.allocationIntent().sqlWriteMode())
                && "INSERT".equals(writePlan.outputHandle().writeMode());
        boolean events = writePlan.outputHandle()
                instanceof org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
        if (events && !retainJoined) {
            throw new IllegalStateException("Realtime event publication requires its original durable joined cohort");
        }
        int window = (append || events) && !writePlan.outputHandle().requiresSingleCdcRange()
                ? MAX_IN_FLIGHT_APPEND_TASKS : 1;
        List<CdcPreparedExecution.JoinedTask> joinedTasks = new ArrayList<>();
        stageTasks(plan.tasks(), window, fragments, eventTimes, joinedTasks);
        String executionId = plan.tasks().get(0).getAttempt().getQueryOrJobId();
        completions.retireBatch(executionId);
        CdcSourceCommitIdentity source = plan.sourceWithEventTime(stream, eventTimes, enrollment,
                Objects.requireNonNull(postStagingInventory, "postStagingInventory").get());
        WriteCommitEntry intent = CdcWriteIntentFactory.create(
                executionId, stream, session,
                writePlan, source, fragments, baseSnapshotId, timestampMs,
                ownerId, ownerIncarnation, executionFencingToken);
        completion.commit(plan, intent, joinedTasks);
        return intent;
    }

    /**
     * Admit disjoint append work with a bounded number of active Worker grants.
     * Terminal arrival frees its own slot, while same-partition ranges and the
     * final publication remain in their original plan order.
     */
    private void stageTasks(List<TaskRequest> tasks, int window, List<byte[]> fragments,
            List<RangeEvidence> eventTimes, List<CdcPreparedExecution.JoinedTask> joinedTasks) {
        var unissued = new ArrayList<PlannedTask>(tasks.size());
        for (int ordinal = 0; ordinal < tasks.size(); ordinal++) {
            var request = tasks.get(ordinal);
            var partitions = request.getCdcIngest().getRangesList().stream()
                    .map(range -> new TopicPartitionOffset(range.getTopic(), range.getPartition()))
                    .collect(Collectors.toUnmodifiableSet());
            unissued.add(new PlannedTask(ordinal, request, partitions));
        }
        var pending = new ArrayList<PendingTask>(window);
        var collected = new CollectedTask[tasks.size()];
        try {
            while (!unissued.isEmpty() || !pending.isEmpty()) {
                var expired = expiredWait(pending);
                if (expired != null) {
                    collectReady(pending, expired, collected);
                    continue;
                }
                if (pending.size() < window) {
                    int eligible = nextEligible(unissued, pending);
                    if (eligible >= 0) {
                        dispatch(unissued.remove(eligible), pending);
                        continue;
                    }
                }
                collectReady(pending, awaitReady(pending), collected);
            }
        } finally {
            // A sibling may still execute. Detach local mailboxes only; late exact
            // Worker drains must still be accepted by the durable issuance owner.
            pending.forEach(item -> item.waiter.close());
        }
        for (var task : collected) {
            fragments.addAll(task.fragments());
            eventTimes.addAll(task.eventTimes());
            task.joined().ifPresent(joinedTasks::add);
        }
    }

    /** A later task may pass an earlier blocked task only when their partition sets do not intersect. */
    private static int nextEligible(List<PlannedTask> unissued, List<PendingTask> pending) {
        Set<TopicPartitionOffset> blocked = new HashSet<>();
        pending.forEach(item -> blocked.addAll(item.planned.partitions()));
        for (int index = 0; index < unissued.size(); index++) {
            var candidate = unissued.get(index);
            if (Collections.disjoint(blocked, candidate.partitions())) {
                return index;
            }
            blocked.addAll(candidate.partitions());
        }
        return -1;
    }

    private void dispatch(PlannedTask planned, List<PendingTask> pending) {
        var task = planned.request();
        String taskId = task.getAttempt().getTaskId();
        if (remainingWait(task).isZero()) {
            throw new IllegalStateException("CDC publication deadline exhausted before dispatch: task=" + taskId);
        }
        var waiter = completions.registerWaiter(taskId);
        pending.add(new PendingTask(planned, waiter));
        dispatcher.dispatch(task);
    }

    private PendingTask expiredWait(List<PendingTask> pending) {
        long now = System.nanoTime();
        for (var task : pending) {
            if (task.waiting && waitBudget(task, now).isZero()) {
                return task;
            }
        }
        return null;
    }

    /** Await a genuine completion, without extending any previously started local wait budget. */
    private PendingTask awaitReady(List<PendingTask> pending) {
        long now = System.nanoTime();
        PendingTask earliest = pending.get(0);
        Duration timeout = taskTimeout;
        for (var item : pending) {
            item.startWaiting(now);
            Duration remaining = waitBudget(item, now);
            if (remaining.compareTo(timeout) <= 0) {
                earliest = item;
                timeout = remaining;
            }
        }
        if (timeout.isZero()) {
            // An already available exact terminal may still be collected at its deadline.
            return earliest;
        }
        try {
            var ready = completions.awaitAny(pending.stream().map(task -> task.waiter).toList(), timeout);
            return pending.stream().filter(task -> task.waiter == ready).findFirst().orElseThrow();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting CDC task "
                    + earliest.planned.request().getAttempt().getTaskId(), interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("CDC task did not report terminal state: task="
                    + earliest.planned.request().getAttempt().getTaskId(), failure);
        }
    }

    private Duration waitBudget(PendingTask pending, long now) {
        Duration admitted = remainingWait(pending.planned.request());
        Duration local = taskTimeout.minus(Duration.ofNanos(Math.max(0L, now - pending.firstWaitNanos)));
        if (local.isNegative()) return Duration.ZERO;
        return admitted.compareTo(local) < 0 ? admitted : local;
    }

    private record PlannedTask(int ordinal, TaskRequest request, Set<TopicPartitionOffset> partitions) { }

    private static final class PendingTask {
        private final PlannedTask planned;
        private final CdcTaskCompletionRegistry.Waiter waiter;
        private boolean waiting;
        private long firstWaitNanos;

        private PendingTask(PlannedTask planned, CdcTaskCompletionRegistry.Waiter waiter) {
            this.planned = planned;
            this.waiter = waiter;
        }

        private void startWaiting(long now) {
            if (!waiting) {
                waiting = true;
                firstWaitNanos = now;
            }
        }
    }

    private record CollectedTask(List<byte[]> fragments, List<RangeEvidence> eventTimes,
            Optional<CdcPreparedExecution.JoinedTask> joined) { }

    private void collectReady(List<PendingTask> pending, PendingTask ready, CollectedTask[] collected) {
        pending.remove(ready);
        collected[ready.planned.ordinal()] = collect(ready);
    }

    private static boolean failedEventBudget(org.pangrova.protocol.v2.TaskReport terminal) {
        if (terminal == null || terminal.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FAILED
                || !terminal.hasError()) return false;
        var error = terminal.getError();
        return error.getErrorClass() == org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_BUDGET_EXHAUSTED
                && PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED.getCode().equals(error.getCode())
                && "worker-cdc".equals(error.getFailedComponent());
    }

    private CollectedTask collect(PendingTask pending) {
        var task = pending.planned.request();
        CdcTaskCompletionRegistry.CompletedTask completed;
        try (var waiter = pending.waiter) {
            completed = await(waiter, task, Duration.ZERO);
            completed.requirePlannedTask(task);
            waiter.retireCompletedTask(completed);
        }
        TaskStatusReport report = completed.report();
        String taskId = task.getAttempt().getTaskId();
        if (task.getCdcIngest().hasRealtimeOutput() && "FAILED".equals(report.state())
                && failedEventBudget(report.canonicalStatus())) {
            throw new PangrovaException(PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED,
                    "Event task exceeded its staging budget. Reduce batch_size or increase the event I/O grant");
        }
        if (!"FINISHED".equals(report.state())) {
            throw new IllegalStateException("CDC task did not finish: task=" + taskId + " state=" + report.state());
        }
        var staged = report.writeResult() == null
                ? List.<byte[]>of() : report.writeResult().commitFragments();
        if (staged.isEmpty() || staged.stream().anyMatch(fragment -> fragment == null || fragment.length == 0)) {
            throw new IllegalStateException(
                    "Completed CDC task has no typed connector commit fragment: task=" + taskId);
        }
        var issued = completed.issued().taskRequest();
        var observed = CdcEventTimeReceipts.decode(issued, report.canonicalStatus());
        if (issued.getCdcIngest().hasRealtimeOutput()) {
            RealtimeEventStageReceipts.requireCompletedTask(issued, staged, observed);
        }
        var evidence = observed.ranges();
        Optional<CdcPreparedExecution.JoinedTask> joined = Optional.empty();
        if (retainJoined) {
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report.canonicalStatus());
            joined = Optional.of(new CdcPreparedExecution.JoinedTask(taskId,
                    Sha256Digests.sha256Hex(compact.getAttempt().toByteArray()), compact.toByteArray()));
        }
        return new CollectedTask(staged, evidence, joined);
    }

    private Duration remainingWait(TaskRequest task) {
        return remainingWait(currentMillis.getAsLong(), task.getDeadlineEpochMs(), taskTimeout);
    }

    static Duration remainingWait(long currentMillis, long deadlineMillis, Duration taskTimeout) {
        Instant now = Instant.ofEpochMilli(currentMillis);
        Instant deadline = Instant.ofEpochMilli(deadlineMillis);
        if (!now.isBefore(deadline)) {
            return Duration.ZERO;
        }
        Duration remaining = Duration.between(now, deadline);
        return remaining.compareTo(taskTimeout) < 0 ? remaining : taskTimeout;
    }

    private CdcTaskCompletionRegistry.CompletedTask await(
            CdcTaskCompletionRegistry.Waiter waiter, TaskRequest task, Duration timeout) {
        String taskId = task.getAttempt().getTaskId();
        try {
            // Zero remaining budget may still consume an already available exact
            // terminal report; it must not wait or imply that an issued task drained.
            return waiter.await(timeout);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting CDC task " + taskId, interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("CDC task did not report terminal state: " + taskId, failure);
        }
    }
}
