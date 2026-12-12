package org.pangrova.coordinator.streaming;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Delivers validated terminal CDC Worker reports to currently registered local waiters.
 *
 * <p>It updates only the coordinator task state machine. It never enters SQL
 * query completion, DML commit, or artifact publication paths. A local waiter
 * does not own durable issuance or execution-drain evidence.</p>
 */
@ThreadSafe
public final class CdcTaskCompletionRegistry {

    private final CoordinatorTaskTracker tracker;
    private final ConcurrentHashMap<String, Waiter> waiters = new ConcurrentHashMap<>();

    public CdcTaskCompletionRegistry(CoordinatorTaskTracker tracker) {
        this.tracker = java.util.Objects.requireNonNull(tracker, "tracker");
    }

    /** Accepts an already validated report and wakes any exact waiter on terminal state. */
    public boolean accept(SubmitTaskRequest expected, TaskStatusReport report, TaskReport canonical) {
        return accept(expected, report, Optional.of(canonical));
    }

    /** Progress reports may omit canonical bytes. Terminal reports require the validated drain. */
    public boolean accept(SubmitTaskRequest expected, TaskStatusReport report, Optional<TaskReport> canonical) {
        java.util.Objects.requireNonNull(expected, "expected");
        java.util.Objects.requireNonNull(report, "report");
        java.util.Objects.requireNonNull(canonical, "canonical");
        String queryId = expected.taskRequest().getAttempt().getQueryOrJobId();
        String taskId = expected.taskRequest().getAttempt().getTaskId();
        if (!isTerminal(report.state())) {
            return tracker.updateTaskState(queryId, taskId, report.state());
        }
        if (canonical.isEmpty() || !canonical.get().equals(report.canonicalStatus())
                || canonical.get().getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED) {
            return false;
        }
        try (var publication = tracker.enterReportPublication(expected, report, false)) {
            if (!publication.publicationCompleted()) {
                tracker.recordExecutionDrain(expected, canonical.get());
                if (!tracker.updateTaskState(queryId, taskId, report.state())) return false;
                publication.accepted();
            }
        }
        // Retain and publish the exact drain above even if the batch no longer waits.
        // A terminal report must never create or reattach an abandoned local mailbox.
        Waiter waiter = waiters.get(taskId);
        if (waiter != null) {
            waiter.terminal.complete(new CompletedTask(expected, report));
        }
        return true;
    }

    /** Registers the sole local waiter before dispatch can produce a terminal report. */
    public Waiter registerWaiter(String taskId) {
        var waiter = new Waiter(taskId);
        if (waiters.putIfAbsent(taskId, waiter) != null) {
            throw new IllegalStateException("CDC task already has a local waiter: " + taskId);
        }
        return waiter;
    }

    /** Waits for any retained terminal among the caller's active bounded mailboxes. */
    Waiter awaitAny(List<Waiter> active, Duration timeout)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (active.isEmpty()) {
            throw new IllegalArgumentException("CDC completion requires at least one active waiter");
        }
        CompletableFuture<?>[] terminals = active.stream().map(waiter -> waiter.terminal)
                .toArray(CompletableFuture<?>[]::new);
        CompletableFuture.anyOf(terminals).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        return active.stream().filter(waiter -> waiter.terminal.isDone()).findFirst().orElseThrow();
    }

    int activeWaiterCount() {
        return waiters.size();
    }

    /** Closing the local waiter never retires the issued execution or its drain evidence. */
    @ThreadSafe
    public final class Waiter implements AutoCloseable {
        private final String taskId;
        private final CompletableFuture<CompletedTask> terminal = new CompletableFuture<>();

        private Waiter(String taskId) {
            this.taskId = java.util.Objects.requireNonNull(taskId, "taskId");
        }

        /** Waits at most the supplied duration for this task's terminal report. */
        public CompletedTask await(Duration timeout)
                throws InterruptedException, ExecutionException, TimeoutException {
            return terminal.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        /** Retires only an actual terminal consumed and checked by the batch owner. */
        void retireCompletedTask(CompletedTask consumed) {
            // Completion is monotonic. Only a normally completed future can
            // deliver the consumed terminal; joining it cannot block.
            if (consumed == null || !terminal.isDone() || terminal.isCompletedExceptionally()
                    || terminal.join() != consumed) {
                throw new IllegalArgumentException("CDC waiter did not deliver the consumed terminal");
            }
            tracker.unregisterRecordedDrainedTask(taskId);
        }

        @Override
        public void close() {
            waiters.remove(taskId, this);
            terminal.cancel(false);
        }
    }

    /** The canonical issued request stays attached to its validated immutable terminal report. */
    public record CompletedTask(SubmitTaskRequest issued, TaskStatusReport report) {
        public CompletedTask {
            java.util.Objects.requireNonNull(issued, "issuedRequest");
            java.util.Objects.requireNonNull(report, "report");
        }

        void requirePlannedTask(TaskRequest planned) {
            var issuedRequest = issued.taskRequest();
            var actualAttempt = issuedRequest.getAttempt();
            var plannedAttempt = planned.getAttempt();
            if (!planned.getCdcIngest().equals(issuedRequest.getCdcIngest())
                    || !planned.getSecurity().equals(issuedRequest.getSecurity())
                    || !actualAttempt.toBuilder().clearWorkerExecutionIdentity().build()
                            .equals(plannedAttempt.toBuilder().clearWorkerExecutionIdentity().build())
                    || plannedAttempt.hasWorkerExecutionIdentity() && !plannedAttempt.equals(actualAttempt)) {
                throw new IllegalStateException(
                        "Completed CDC task differs from its original planned source and attempt");
            }
        }
    }

    void retireBatch(String executionId) {
        tracker.sealQueryIssuance(executionId);
        tracker.retireQueryIssuance(executionId);
    }

    private static boolean isTerminal(String state) {
        return "FINISHED".equals(state) || "FAILED".equals(state) || "CANCELLED".equals(state);
    }
}
