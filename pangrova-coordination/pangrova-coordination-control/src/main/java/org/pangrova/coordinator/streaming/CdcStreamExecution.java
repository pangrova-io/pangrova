package org.pangrova.coordinator.streaming;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.coordinator.query.task.report.CdcEventTimeReceipts;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Executes one planned CDC batch through dispatch, terminal reports, journaled
 * publication, and post-publication offset acknowledgement.
 */
public final class CdcStreamExecution {

    private final CdcTaskDispatchPort dispatcher;
    private final CdcTaskCompletionRegistry completions;
    private final WriteCommitJournal journal;
    private final CdcWriteCommitCoordinator.Publisher publisher;
    private final CdcWriteCommitCoordinator.OffsetAcker offsetAcker;
    private final Duration taskTimeout;
    private final Optional<CdcWatermarkPolicy> enrollment;
    private final LongSupplier currentMillis;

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

    CdcStreamExecution(CdcTaskDispatchPort dispatcher, CdcTaskCompletionRegistry completions,
            WriteCommitJournal journal, CdcWriteCommitCoordinator.Publisher publisher,
            CdcWriteCommitCoordinator.OffsetAcker offsetAcker, Duration taskTimeout,
            Optional<CdcWatermarkPolicy> enrollment, LongSupplier currentMillis) {
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.completions = Objects.requireNonNull(completions, "completions");
        this.journal = Objects.requireNonNull(journal, "journal");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.offsetAcker = Objects.requireNonNull(offsetAcker, "offsetAcker");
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
        for (TaskRequest task : plan.tasks()) {
            CdcTaskCompletionRegistry.CompletedTask completed;
            String taskId = task.getAttempt().getTaskId();
            // Every TaskRequest carries the original publication deadline.
            // Do not start a later stage with a fresh per-task wait budget.
            if (remainingWait(task).isZero()) {
                throw new IllegalStateException("CDC publication deadline exhausted before dispatch: task=" + taskId);
            }
            try (var waiter = completions.registerWaiter(taskId)) {
                dispatcher.dispatch(task);
                completed = await(waiter, task);
                completed.requirePlannedTask(task);
                waiter.retireCompletedTask(completed);
            }
            TaskStatusReport report = completed.report();
            if (!"FINISHED".equals(report.state())) {
                throw new IllegalStateException(
                        "CDC task did not finish: task=" + task.getAttempt().getTaskId()
                                + " state=" + report.state());
            }
            var staged = report.writeResult() == null
                    ? List.<byte[]>of() : report.writeResult().commitFragments();
            if (staged.isEmpty() || staged.stream().anyMatch(fragment -> fragment == null || fragment.length == 0)) {
                throw new IllegalStateException("Completed CDC task has no typed connector commit fragment: task="
                        + task.getAttempt().getTaskId());
            }
            eventTimes.addAll(CdcEventTimeReceipts.decode(
                    completed.issued().taskRequest(), report.canonicalStatus()).ranges());
            fragments.addAll(staged);
        }
        String executionId = plan.tasks().get(0).getAttempt().getQueryOrJobId();
        completions.retireBatch(executionId);
        CdcSourceCommitIdentity source = plan.sourceWithEventTime(stream, eventTimes, enrollment,
                Objects.requireNonNull(postStagingInventory, "postStagingInventory").get());
        WriteCommitEntry intent = CdcWriteIntentFactory.create(
                executionId, stream, session,
                writePlan, source, fragments, baseSnapshotId, timestampMs,
                ownerId, ownerIncarnation, executionFencingToken);
        new CdcWriteCommitCoordinator(journal, publisher,
                (actualSource, fingerprint) -> {
                    plan.requireCommittedSource(actualSource);
                    offsetAcker.acknowledge(actualSource, fingerprint);
                })
                .commit(intent);
        return intent;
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
            CdcTaskCompletionRegistry.Waiter waiter, TaskRequest task) {
        String taskId = task.getAttempt().getTaskId();
        try {
            // Zero remaining budget may still consume an already available exact
            // terminal report; it must not wait or imply that an issued task drained.
            return waiter.await(remainingWait(task));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting CDC task " + taskId, interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("CDC task did not report terminal state: " + taskId, failure);
        }
    }
}
