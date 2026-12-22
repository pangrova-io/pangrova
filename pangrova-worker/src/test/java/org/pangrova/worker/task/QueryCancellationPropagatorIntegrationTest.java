package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskState;

import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for F-WORKER-EXEC-06: Proves that the cancellation propagator
 * index is populated by task submissions and cleaned up on terminal transitions,
 * enabling query-level cancellation to reach all belonging tasks.
 */
class QueryCancellationPropagatorIntegrationTest {

    private TaskManager taskManager;
    private QueryCancellationPropagator propagator;

    @BeforeEach
    void setUp() {
        taskManager = TaskManager.forHttpWiringOnly();
        propagator = new QueryCancellationPropagator(taskManager);
        taskManager.setCancellationPropagator(propagator);
    }

    @org.junit.jupiter.api.AfterEach
    void closeManager() {
        taskManager.close();
    }

    @Test
    void submitTask_registersWithPropagator() {
        taskManager.submitTask(requestForQuery("query-1"));

        assertThat(propagator.trackedQueryCount()).isEqualTo(1);
        assertThat(propagator.taskCountForQuery("query-1")).isEqualTo(1);
    }

    @Test
    void submitMultipleTasks_sameQuery_allRegistered() {
        taskManager.submitTask(requestForQuery("query-1"));
        taskManager.submitTask(requestForQuery("query-1"));
        taskManager.submitTask(requestForQuery("query-1"));

        assertThat(propagator.trackedQueryCount()).isEqualTo(1);
        assertThat(propagator.taskCountForQuery("query-1")).isEqualTo(3);
    }

    @Test
    void submitTasks_differentQueries_trackedSeparately() {
        taskManager.submitTask(requestForQuery("query-A"));
        taskManager.submitTask(requestForQuery("query-A"));
        taskManager.submitTask(requestForQuery("query-B"));

        assertThat(propagator.trackedQueryCount()).isEqualTo(2);
        assertThat(propagator.taskCountForQuery("query-A")).isEqualTo(2);
        assertThat(propagator.taskCountForQuery("query-B")).isEqualTo(1);
    }

    @Test
    void cancelQuery_cancelsAllBelongingTasks() {
        String task1 = taskManager.submitTask(requestForQuery("query-1"));
        String task2 = taskManager.submitTask(requestForQuery("query-1"));

        // Both tasks are in INITIALIZING — cancellable
        int cancelled = propagator.cancelQuery("query-1");

        assertThat(cancelled).isEqualTo(2);
        assertThat(taskManager.getTaskState(task1))
                .hasValue(TaskState.CANCELLED);
        assertThat(taskManager.getTaskState(task2))
                .hasValue(TaskState.CANCELLED);
    }

    @Test
    void cancelQuery_doesNotAffectOtherQueries() {
        String taskA = taskManager.submitTask(requestForQuery("query-A"));
        String taskB = taskManager.submitTask(requestForQuery("query-B"));

        propagator.cancelQuery("query-A");

        assertThat(taskManager.getTaskState(taskA))
                .hasValue(TaskState.CANCELLED);
        assertThat(taskManager.getTaskState(taskB))
                .hasValue(TaskState.INITIALIZING);
        assertThat(propagator.taskCountForQuery("query-B")).isEqualTo(1);
    }

    @Test
    void taskTerminalTransition_deregistersFromPropagator() {
        String taskId = taskManager.submitTask(requestForQuery("query-1"));

        // Verify registered
        assertThat(propagator.taskCountForQuery("query-1")).isEqualTo(1);

        // Cancel the task directly (transitions to CANCELLED terminal state)
        TaskCancelResult result = taskManager.cancelTask(taskId);
        assertThat(result.isSuccess()).isTrue();

        // The deregistration should have removed the task from propagator index
        assertThat(propagator.taskCountForQuery("query-1")).isEqualTo(0);
        assertThat(propagator.trackedQueryCount()).isEqualTo(0);
    }

    @Test
    void partialTaskCompletion_preservesRemainingTasks() {
        String task1 = taskManager.submitTask(requestForQuery("query-1"));
        String task2 = taskManager.submitTask(requestForQuery("query-1"));

        // Cancel only one task
        taskManager.cancelTask(task1);

        // The remaining task should still be tracked
        assertThat(propagator.taskCountForQuery("query-1")).isEqualTo(1);
        assertThat(propagator.trackedQueryCount()).isEqualTo(1);

        // Cancel the query — should still find and cancel the remaining task
        int cancelled = propagator.cancelQuery("query-1");
        assertThat(cancelled).isEqualTo(1);
        assertThat(taskManager.getTaskState(task2))
                .hasValue(TaskState.CANCELLED);
    }

    @Test
    void cancelQuery_returnsZero_afterAllTasksAlreadyTerminal() {
        String task1 = taskManager.submitTask(requestForQuery("query-1"));
        String task2 = taskManager.submitTask(requestForQuery("query-1"));

        // Cancel both tasks individually (terminal transitions deregister them)
        taskManager.cancelTask(task1);
        taskManager.cancelTask(task2);

        // Query-level cancel should find nothing in the index
        int cancelled = propagator.cancelQuery("query-1");
        assertThat(cancelled).isEqualTo(0);
    }

    @Test
    void noPropagator_submitSucceedsWithoutError() {
        // TaskManager without propagator — validates null-safety
        try (var bare = TaskManager.forHttpWiringOnly()) {
            String taskId = bare.submitTask(requestForQuery(bare, "query-1"));
            assertThat(taskId).isNotNull();
            assertThat(bare.getTaskState(taskId)).hasValue(TaskState.INITIALIZING);
        }
    }

    private int taskCounter = 0;

    private SubmitTaskRequest requestForQuery(String queryId) {
        return requestForQuery(taskManager, queryId);
    }

    private SubmitTaskRequest requestForQuery(TaskManager manager, String queryId) {
        var request = CanonicalTaskRequestTestFixture.builder(
                "task-" + (taskCounter++), queryId, 0, 0,
                TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        request.getAttemptBuilder().setWorkerExecutionIdentity(manager.workerExecutionIdentity().toProto());
        return SubmitTaskRequest.from(request.build());
    }
}
