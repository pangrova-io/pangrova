package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.state.TaskStateTransitions;

import java.time.Instant;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The per-query live set must answer exactly what the retired full-registry scan answered. */
class WorkerTaskRegistryLiveTasksTest {

    @Test
    void onlyTheLastLiveTaskOfAQueryReportsTheQueryDrained() {
        var tasks = new WorkerTaskRegistry(8, TaskLifecycleMetrics.disabled());
        var first = running("first", "query-a");
        var second = running("second", "query-a");
        var other = running("other", "query-b");
        tasks.register(first);
        tasks.register(second);
        tasks.register(other);

        finish(first);
        assertThat(tasks.releaseLiveTask(first)).isEqualTo(!scanHasLiveTask(tasks, "query-a"));
        finish(second);
        assertThat(tasks.releaseLiveTask(second)).isEqualTo(!scanHasLiveTask(tasks, "query-a"));
        assertThat(scanHasLiveTask(tasks, "query-b")).isTrue();
    }

    @Test
    void liveAccountingMatchesTheRegisteredNonTerminalScanThroughInterleavings() {
        var tasks = new WorkerTaskRegistry(16, TaskLifecycleMetrics.disabled());
        var a1 = running("a1", "query-a");
        var a2 = running("a2", "query-a");
        var rolledBack = running("a3", "query-a");
        var b1 = running("b1", "query-b");
        tasks.register(a1);
        tasks.register(a2);
        tasks.register(rolledBack);
        tasks.register(b1);

        assertThat(tasks.remove(rolledBack)).isTrue();
        finish(a1);
        assertThat(tasks.releaseLiveTask(a1)).isEqualTo(!scanHasLiveTask(tasks, "query-a"));
        finish(b1);
        assertThat(tasks.releaseLiveTask(b1)).isTrue();
        finish(a2);
        assertThat(tasks.releaseLiveTask(a2)).isTrue();
        assertThat(tasks.releaseLiveTask(a2)).isTrue();
        assertThat(tasks.values()).containsExactlyInAnyOrder(a1, a2, b1);
    }

    @Test
    void rollbackRemovalThenReinsertKeepsTheQueryLive() {
        var tasks = new WorkerTaskRegistry(8, TaskLifecycleMetrics.disabled());
        var rolledBack = running("rolled-back", "query");
        var survivor = running("survivor", "query");
        tasks.register(rolledBack);
        tasks.register(survivor);

        assertThat(tasks.remove(rolledBack)).isTrue();
        assertThat(tasks.releaseLiveTask(rolledBack)).isFalse();
        tasks.retainForCleanup(rolledBack);
        finish(survivor);
        assertThat(tasks.releaseLiveTask(survivor)).isFalse();
        finish(rolledBack);
        assertThat(tasks.releaseLiveTask(rolledBack)).isTrue();
    }

    @Test
    void aTerminalTaskIsNeverCountedAsLive() {
        var tasks = new WorkerTaskRegistry(8, TaskLifecycleMetrics.disabled());
        var terminal = running("terminal", "query");
        finish(terminal);
        tasks.register(terminal);

        assertThat(scanHasLiveTask(tasks, "query")).isFalse();
        assertThat(tasks.releaseLiveTask(terminal)).isTrue();
    }

    @Test
    void aRejectedConflictingOwnerLeavesNoLiveId() {
        var tasks = new WorkerTaskRegistry(8, TaskLifecycleMetrics.disabled());
        var owner = running("shared", "query");
        finish(owner);
        tasks.register(owner);
        var impostor = running("shared", "query");

        assertThatThrownBy(() -> tasks.register(impostor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Task resource owner already exists: shared");
        assertThat(tasks.releaseLiveTask(impostor)).isTrue();
    }

    @Test
    void terminalStatesAreOwnedByTheTransitionTable() {
        var terminal = new java.util.ArrayList<TaskState>();
        for (TaskState state : TaskState.values()) {
            if (TaskStateTransitions.isTerminal(state)) {
                terminal.add(state);
            }
        }
        assertThat(terminal).containsExactlyInAnyOrder(
                TaskState.FINISHED, TaskState.FAILED, TaskState.CANCELLED);
    }

    private static boolean scanHasLiveTask(WorkerTaskRegistry tasks, String queryId) {
        return tasks.values().stream()
                .filter(task -> task.queryId().equals(queryId))
                .anyMatch(task -> !TaskStateTransitions.isTerminal(task.getState()));
    }

    private static TaskInfo running(String taskId, String queryId) {
        var info = new TaskInfo(taskId, org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request(taskId, queryId, 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        assertThat(info.compareAndSetState(TaskState.RECEIVED, TaskState.INITIALIZING)).isTrue();
        assertThat(info.compareAndSetState(TaskState.INITIALIZING, TaskState.RUNNING)).isTrue();
        return info;
    }

    private static void finish(TaskInfo info) {
        assertThat(info.compareAndSetState(TaskState.RUNNING, TaskState.FINISHED)).isTrue();
    }
}
