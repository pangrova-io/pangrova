package org.pangrova.worker.task;

import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.sdk.metrics.WorkerMetrics;
import org.pangrova.worker.enums.TaskState;

/**
 * Records the task lifecycle instruments owned by {@link WorkerMetrics}.
 *
 * <p>Observations carry no dimensional attributes: a task record has no tenant accessor and
 * descriptor-backed tasks carry no request, so an attribute set could only be fabricated.</p>
 *
 * <p>Pairing is owned by the caller. {@code tasks.running} moves once per task record, because the
 * task itself holds an exactly-once observation claim that survives live-set removal, insert
 * rollback and impostor task records. Terminal observations happen exactly once per terminal
 * transition. {@code task.duration} is recorded for every terminal state, including cancellation;
 * {@code tasks.completed} and {@code tasks.failed} count only their own outcomes.</p>
 */
public final class TaskLifecycleMetrics {

    private final WorkerMetrics metrics;

    public TaskLifecycleMetrics(WorkerMetrics metrics) {
        this.metrics = java.util.Objects.requireNonNull(metrics, "metrics");
    }

    /** Owner for task managers assembled without an observability pipeline. */
    public static TaskLifecycleMetrics disabled() {
        return new TaskLifecycleMetrics(
                new WorkerMetrics(new NoOpMetricsProvider(), () -> 0.0, () -> 0.0));
    }

    void observeReceived() {
        metrics.getTasksReceived().add(1);
    }

    void observeRunningStart() {
        metrics.getTasksRunning().add(1);
    }

    void observeRunningEnd() {
        metrics.getTasksRunning().add(-1);
    }

    void observeTerminal(TaskInfo info, TaskState terminal) {
        var terminalTime = info.terminalTime();
        if (terminalTime == null) {
            throw new IllegalStateException(
                    "Terminal task has no terminal instant: " + info.taskId());
        }
        if (terminal == TaskState.FINISHED) {
            metrics.getTasksCompleted().add(1);
        } else if (terminal == TaskState.FAILED) {
            metrics.getTasksFailed().add(1);
        }
        long elapsedMillis = terminalTime.toEpochMilli() - info.startTime().toEpochMilli();
        metrics.getTaskDuration().record(Math.max(0L, elapsedMillis) / 1000.0);
    }
}
