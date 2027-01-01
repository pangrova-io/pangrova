package org.pangrova.coordinator.query.task;


import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.query.api.enums.StageState;

import com.google.protobuf.CodedOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.query.api.stage.StageCompletionCallback;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.TaskTerminalRegistry;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;

import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Preserves the original producer report across the HTTP, scheduler and durable store boundaries. */
class TaskStatusReceiverDurableProducerIntegrationTest {
    private static final GenerationJobKey KEY = new GenerationJobKey("report-tenant", "report-job");
    private static final String TASK = "producer-task";
    private final java.util.List<GenerationStageExecutionStore.ProducerCompletion> writes =
            new java.util.ArrayList<>();
    private int routeReads;
    private boolean admitted = true;
    private CoordinatorGenerationExecutionFixtures executions;
    private ExecutionAnchor anchor;
    private CoordinatorTaskTracker tracker;
    private QueryManager queries;
    private TaskStatusReceiver receiver;
    private Stage producer;
    private SubmitTaskRequest request;
    private final AtomicBoolean committedAtStageFinish = new AtomicBoolean();


    private <T> T capture(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findExecutionJob" -> {
                        routeReads++;
                        assertThat(args[0]).isEqualTo(KEY.executionId());
                        yield java.util.Optional.of(KEY);
                    }
                    case "completeProducer" -> {
                        var original = (GenerationStageExecutionStore.ProducerCompletion) args[0];
                        assertThat(original.job()).isEqualTo(KEY);
                        assertThat(original.stageId()).isEqualTo(1);
                        assertThat(original.partitionId()).isZero();
                        assertThat(original.executionOwner().fencingToken()).isEqualTo(anchor.fencingToken());
                        if (admitted) writes.add(original);
                        yield admitted;
                    }
                    default -> throw new AssertionError("Unexpected authority operation " + method);
                }));
    }

    @BeforeEach
    void setUp() throws Exception {
        executions = new CoordinatorGenerationExecutionFixtures(
                new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        var builds = capture(org.pangrova.persistence.generation.api.job.GenerationJobStore.class);
        var stages = capture(GenerationStageExecutionStore.class);
        anchor = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "report-coordinator", 8);
        tracker = new CoordinatorTaskTracker();
        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        workers.registerWorker(TestWorkerInfoBuilder.active("worker-1", "localhost", 8080, 8081));
        queries = queryManager(workers, tracker);
        var terminal = new TaskTerminalRegistry(KEY.executionId());
        producer = producerStage();
        producer.addTaskId(TASK);
        terminal.register(KEY.executionId(), TASK, producer);
        producer.stateMachine().addStateChangeListener((stageId, oldState, newState) -> {
            if (newState == StageState.FINISHED) {
                committedAtStageFinish.set(writes.size() == 1);
            }
        });
        StageCompletionCallback callback = new StageCompletionCallback() {
            @Override
            public void onTaskTerminal(String queryId, String taskId, String state,
                    org.pangrova.query.api.error.QueryFailure error) {
                terminal.onTerminal(queryId, taskId, state, error);
            }

            @Override public boolean ownsQueryCompletion(String queryId) { return true; }

            @Override
            public boolean isQueryComplete(String queryId) {
                return producer.stateMachine().getState() == StageState.FINISHED;
            }

            @Override
            public void onQueryTerminal(String queryId, java.util.function.Consumer<Boolean> listener) {
                listener.accept(true);
            }
        };
        receiver = new TaskStatusReceiver(new TaskStatusReceiverContext(queries, tracker, workers,
                null, null, null, null, null, null, callback, null, new org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal(),
                new DurableGenerationWorkReportSink(builds, stages)));
        request = request(7);
        registerTask(request);
    }

    @AfterEach
    void closeProcesses() {
        if (executions != null) executions.close();
    }

    @Test
    void originalNativeWireCommitsBeforeTheOrdinaryDagTerminalAndNeverCreatesAUserQuery() throws Exception {
        byte[] original = originalWire(request);
        assertThat(original).isNotEqualTo(TaskReport.parseFrom(original).toByteArray());
        var delivery = org.pangrova.protocol.http.TaskStatusDelivery.newBuilder()
                .setRole(org.pangrova.protocol.http.TaskRole.TASK_ROLE_COMPUTE)
                .setWorkerId("worker-1").setSequence(1).setTimestampMs(System.currentTimeMillis())
                .setTerminalReport(com.google.protobuf.ByteString.copyFrom(original)).build();
        var received = org.pangrova.protocol.rest.task.TaskStatusWire.decode(delivery.toByteArray());
        assertThat(received.terminalEvidence().bytes()).isEqualTo(delivery.getTerminalReport());
        assertThat(receiver.onTaskStatus(received)).isTrue();
        assertThat(committedAtStageFinish).isTrue();
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.FINISHED);
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.FINISHED);
        assertThat(queries.getQueryState(KEY.executionId())).isEmpty();
        assertThat(writes).singleElement().satisfies(row ->
                assertThat(row.originalWireBytes()).containsExactly(original));
    }

    @Test
    void rejectedProducerCannotAdvanceTheStage() throws Exception {
        admitted = false;
        var finished = status(request, originalWire(request));
        assertThat(receiver.onTaskStatus(finished)).isFalse();
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.RUNNING);
        assertThat(writes).isEmpty();
    }

    @Test
    void runningDurableProducerDoesNotNeedAnExecutionRouteRead() throws Exception {
        var attempt = request.taskRequest().getAttempt();
        byte[] bytes = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_RUNNING)
                .setCoverage(CoverageReport.newBuilder().setExpectedWorkUnits(1))
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE).build().toByteArray();
        var report = new TaskStatusReport(TASK, KEY.executionId(), 1, 0, "COMPUTE", "worker-1", "RUNNING",
                null, null, null, 1, System.currentTimeMillis(), null, null, TaskAttemptDescriptor.from(attempt), bytes);
        assertThat(receiver.onTaskStatus(report)).isTrue();
        assertThat(routeReads).isZero();
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.RUNNING);
    }

    @Test
    void pendingCompletionCannotCommitAndIsRetryableAfterRealScheduling() throws Exception {
        tracker.unregisterUndispatchedTask(KEY.executionId(), TASK);
        tracker.registerTask(KEY.executionId(), TASK);
        tracker.registerTaskRequest(TASK, request);
        tracker.registerTaskAttempt(TASK, TaskAttemptDescriptor.from(request.taskRequest().getAttempt()));
        var finished = status(request, originalWire(request));
        assertThat(receiver.onTaskStatus(finished)).isFalse();
        assertThat(writes.size()).isZero();
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.RUNNING);
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.PENDING);
        tracker.markScheduled(KEY.executionId(), TASK);
        assertThat(receiver.onTaskStatus(finished)).isTrue();
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.FINISHED);
    }

    @Test
    void duplicateTerminalNeverRecommitsOrReopensTheSharedStage() throws Exception {
        var finished = status(request, originalWire(request));
        assertThat(receiver.onTaskStatus(finished)).isTrue();
        assertThat(receiver.onTaskStatus(finished)).isTrue();
        var duplicate = new TaskStatusReport(TASK, KEY.executionId(), 1, 0, "COMPUTE", "worker-1", "FINISHED",
                null, null, null, 2, System.currentTimeMillis(), null, null,
                finished.attempt(), finished.canonicalTaskReport());
        assertThat(receiver.onTaskStatus(duplicate)).isFalse();
        assertThat(writes.size()).isEqualTo(1);
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.FINISHED);
    }

    @Test
    void preparedIdentityWithoutRegisteredTaskCannotCommitAProducerWinner() throws Exception {
        tracker.unregisterUndispatchedTask(KEY.executionId(), TASK);
        tracker.registerTaskRequest(TASK, request);
        tracker.registerTaskAttempt(TASK, TaskAttemptDescriptor.from(request.taskRequest().getAttempt()));
        assertThat(receiver.onTaskStatus(status(request, originalWire(request)))).isFalse();
        assertThat(writes.size()).isZero();
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.RUNNING);
        assertThat(committedAtStageFinish).isFalse();
    }

    private void registerTask(SubmitTaskRequest submitted) {
        tracker.registerTask(KEY.executionId(), TASK);
        tracker.markScheduled(KEY.executionId(), TASK);
        tracker.registerTaskRequest(TASK, submitted);
        tracker.registerTaskAttempt(TASK, TaskAttemptDescriptor.from(submitted.taskRequest().getAttempt()));
    }

    private SubmitTaskRequest request(long epoch) {
        var builder = CanonicalTaskRequestTestFixture.builder(TASK, KEY.executionId(), 1, 0,
                TaskKind.TASK_KIND_SHUFFLE_WRITE, new byte[]{1});
        builder.getAttemptBuilder().setPlanEpoch(epoch).setAttemptId(1)
                .setFencingToken(1L).setControlEpoch(8L)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()));
        builder.getSecurityBuilder().setTenantId(KEY.tenantId()).setPrincipal("builder");
        return SubmitTaskRequest.from(builder.build());
    }

    private static byte[] originalWire(SubmitTaskRequest submitted) throws Exception {
        var coverage = CoverageReport.newBuilder().setExpectedWorkUnits(1).setCompletedWorkUnits(1)
                .setCoverageRatio(1).setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE).build();
        var bytes = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(bytes);
        output.writeEnum(TaskReport.REPORT_ORIGIN_FIELD_NUMBER, TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE.getNumber());
        output.writeMessage(TaskReport.COVERAGE_FIELD_NUMBER, coverage);
        output.writeEnum(TaskReport.STATE_FIELD_NUMBER, TaskState.TASK_STATE_FINISHED.getNumber());
        output.writeMessage(TaskReport.ATTEMPT_FIELD_NUMBER, submitted.taskRequest().getAttempt());
        output.flush();
        return bytes.toByteArray();
    }

    private static TaskStatusReport status(SubmitTaskRequest submitted, byte[] bytes) {
        var attempt = submitted.taskRequest().getAttempt();
        return new TaskStatusReport(TASK, KEY.executionId(), 1, 0, "COMPUTE", "worker-1", "FINISHED",
                null, null, null, 1, System.currentTimeMillis(), null, null, TaskAttemptDescriptor.from(attempt), bytes);
    }

    private Stage producerStage() {
        var serialized = new AuthorizedStageGraph.SerializedStage(1, 1, "COMPUTE",
                new SerializedPlanFragment(new byte[]{1}, List.of(), List.of()), List.of(), List.of("id"), List.of(), List.of(), -1, -1);
        var stage = Stage.create(new StageNode(1, serialized, 1, "COMPUTE", List.of()), KEY.executionId());
        stage.stateMachine().tryTransitionTo(StageState.SCHEDULING);
        stage.stateMachine().tryTransitionTo(StageState.RUNNING);
        return stage;
    }

    private static QueryManager queryManager(WorkerManager workers, CoordinatorTaskTracker tracker) {
        var scheduler = new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty());
        var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider());
        var dispatcher = new QueryDispatcher(QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null,
                remote, scheduler, workers, tracker, null, null, null, 0L), null, null);
        return new QueryManager(QueryManagerTestContexts.minimal(dispatcher, new NoOpTracingProvider()));
    }
}
