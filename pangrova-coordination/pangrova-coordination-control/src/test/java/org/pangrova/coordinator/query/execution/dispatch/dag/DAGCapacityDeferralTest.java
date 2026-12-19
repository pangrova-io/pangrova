package org.pangrova.coordinator.query.execution.dispatch.dag;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexBuilder;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.query.api.enums.StageState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Ordinary real Coordinator placement, journal and exact tracker; transport ACKs are test-only. */
class DAGCapacityDeferralTest {
    private static final String QUERY = "deferred-query";
    private static final String OTHER = "other-query";
    private static final String BLOCKER = "other-prepared-task";
    private static final long MEMORY = 128L * 1024 * 1024;

    @Test
    void actualUnenteredGrantDefersThenExactlyOneOriginalCohortIssues() throws Exception {
        try (var fixture = new Fixture()) {
            var result = fixture.start(5000);
            fixture.requirePending();
            fixture.release();
            assertThat(fixture.sent.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.sends.get()).isOne();
            assertThat(fixture.tenantLookups.get()).isOne();
            assertThat(fixture.tracker.getTaskIds(QUERY)).hasSize(1);
            var issued = fixture.request.get();
            assertThat(issued.taskRequest().getAttempt().getPlanEpoch()).isOne();
            assertThat(issued.taskRequest().getAttempt().getWorkerExecutionIdentity())
                    .isEqualTo(fixture.worker.workerExecutionIdentity().toProto());
            assertThat(fixture.tracker.outstandingMemoryGrants(fixture.worker).preparedBytes()).isZero();
            var grant = issued.taskRequest().getResourceGrant();
            assertThat(grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes()).isEqualTo(MEMORY);
            fixture.response.complete(new DispatchResult("localhost", issued.taskRequest().getAttempt().getTaskId(),
                    new ResultEndpoint("localhost", 8081, "fixture-ticket", "grpc")));
            assertThat(fixture.ready.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(result.isDone()).isFalse();
            fixture.engine.clearQuery(QUERY);
        }
    }

    @Test
    void deferralRequiresAWholeCohortAndADifferentExactExecution() {
        try (var fixture = new Fixture()) {
            var bound = fixture.selector.bindStagePlacement("fixture-tenant");
            assertThatThrownBy(() -> bound.selectCohortWorker("fixture-tenant", List.of(), List.of(),
                    0, Map.of(), Map.of())).isInstanceOfSatisfying(
                    org.pangrova.coordinator.exception.CohortCapacityPendingException.class, pending -> {
                        assertThat(pending.canDeferWholeCohort(2, QUERY)).isTrue();
                        assertThat(pending.canDeferWholeCohort(3, QUERY)).isFalse();
                        assertThat(pending.canDeferWholeCohort(2, OTHER)).isFalse();
                        assertThat(pending.awaitingDrain()).isTrue();
                        fixture.release();
                        assertThat(pending.awaitingDrain()).isFalse();
                    });
        }
    }

    @Test
    void enteringTheOriginalBlockerDoesNotReleaseTheDeferredCohort() throws Exception {
        try (var fixture = new Fixture()) {
            var result = fixture.start(5000);
            fixture.requirePending();
            var witness = fixture.tracker.preparedWorkerGrants(fixture.worker).attempts().get(0);
            fixture.tracker.enterTaskDispatch(fixture.blocker);
            assertThat(fixture.tracker.preparedWorkerGrants(fixture.worker).bytes()).isZero();
            assertThat(fixture.tracker.retainsWorkerGrant(witness)).isTrue();
            assertThat(fixture.tracker.updateTaskState(OTHER, BLOCKER, "FINISHED")).isTrue();
            await().during(Duration.ofMillis(150)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                assertThat(fixture.sends.get()).isZero();
                assertThat(fixture.tracker.getTaskIds(QUERY)).isEmpty();
                assertThat(fixture.tracker.outstandingMemoryGrants(fixture.worker).enteredBytes()).isEqualTo(MEMORY);
            });
            fixture.tracker.recordExecutionDrain(fixture.blocker, org.pangrova.protocol.v2.TaskReport.newBuilder()
                    .setAttempt(fixture.blocker.taskRequest().getAttempt())
                    .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                    .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState
                            .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build());
            assertThat(fixture.tracker.retainsWorkerGrant(witness)).isFalse();
            assertThat(fixture.sent.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.sends.get()).isOne();
            assertThat(fixture.tenantLookups.get()).isOne();
            fixture.response.completeExceptionally(new NoAvailableWorkerException("fixture transport stopped"));
            assertThatThrownBy(result::join).hasStackTraceContaining("fixture transport stopped");
        }
    }

    @Test
    void cancellationWhileWaitingCannotIssueAfterCapacityReturns() {
        try (var fixture = new Fixture()) {
            var result = fixture.start(5000);
            fixture.requirePending();
            fixture.engine.cancelLiveDispatch(QUERY);
            assertThatThrownBy(result::join).hasStackTraceContaining("Query dispatch was cleared");
            fixture.tracker.sealQueryIssuance(QUERY);
            fixture.release();
            fixture.requireNeverIssued();
        }
    }

    @Test
    void existingQueryTimeoutWhileWaitingCannotIssueAfterCapacityReturns() {
        try (var fixture = new Fixture()) {
            var result = fixture.start(100);
            assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(PangrovaException.class)
                    .hasStackTraceContaining("DAG dispatch timed out");
            fixture.tracker.sealQueryIssuance(QUERY);
            fixture.release();
            fixture.requireNeverIssued();
        }
    }

    @Test
    void actualTransportFailureAfterIssuanceIsNotAPlacementDeferral() throws Exception {
        try (var fixture = new Fixture()) {
            var result = fixture.start(5000);
            fixture.requirePending();
            fixture.release();
            assertThat(fixture.sent.await(5, TimeUnit.SECONDS)).isTrue();
            fixture.response.completeExceptionally(new NoAvailableWorkerException(
                    "ordinary Worker admission rejected"));
            assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                    .hasStackTraceContaining("ordinary Worker admission rejected");
            await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                assertThat(fixture.sends.get()).isOne();
                assertThat(fixture.tracker.outstandingMemoryGrants(fixture.worker).enteredBytes()).isPositive();
            });
        }
    }

    @Test
    void partialCohortAcknowledgementCannotReissueEitherEnteredTask() throws Exception {
        try (var fixture = new Fixture(true)) {
            var result = fixture.start(5000);
            fixture.requirePending();
            fixture.release();
            assertThat(fixture.sent.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.requests).hasSize(2);
            var first = fixture.requests.get(0).taskRequest().getAttempt().getTaskId();
            var second = fixture.requests.get(1).taskRequest().getAttempt().getTaskId();
            assertThat(first).isNotEqualTo(second);
            fixture.response.complete(new DispatchResult("localhost", first, null));
            fixture.secondResponse.completeExceptionally(new NoAvailableWorkerException(
                    "second ordinary Worker admission rejected"));
            assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                    .hasStackTraceContaining("second ordinary Worker admission rejected");
            await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                assertThat(fixture.sends.get()).isEqualTo(2);
                assertThat(fixture.tracker.outstandingMemoryGrants(fixture.worker).enteredBytes()).isEqualTo(MEMORY);
                assertThat(fixture.tracker.getTaskIds(QUERY)).containsExactlyInAnyOrder(first, second);
            });
        }
    }

    @Test
    void fastRootCompletionCannotIssueSiblingsDuringInitialPlacement() throws Exception {
        var cluster = RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(new JavaTypeFactoryImpl()));
        var fragment = new PlanFragment(LogicalValues.createOneRow(cluster), -1L, -1L);
        var first = new StageNode(1, fragment, 1, "COMPUTE", List.of());
        var placing = new StageNode(2, fragment, 1, "COMPUTE", List.of());
        var sibling = new StageNode(3, fragment, 1, "COMPUTE", List.of());
        var output = new StageNode(4, fragment, 1, "OUTPUT", List.of());
        var roots = List.of(1, 2, 3);
        var edges = roots.stream().map(id -> new StageEdge(id, 4, ShuffleType.SINGLETON, List.of(),
                "exchange-" + id, 1, BatchSerde.BATCH_SERDE_ARROW_BATCH, true)).toList();
        var dag = StageDAG.fromNodes(List.of(first, placing, sibling, output),
                Map.of(4, roots), edges).withStages(QUERY);
        var quick = dag.findStage(1).stateMachine();
        var callback = new CompletableFuture<List<Integer>>();
        quick.addStateChangeListener((id, old, current) -> {
            if (current == StageState.FINISHED) {
                callback.complete(DAGDispatchEngine.readyDownstream(dag, java.util.Set.of(1, 2)).stream()
                        .map(stage -> stage.stageId()).toList());
            }
        });
        quick.transitionTo(StageState.SCHEDULING);
        quick.transitionTo(StageState.RUNNING);
        dag.findStage(2).stateMachine().transitionTo(StageState.SCHEDULING);
        CompletableFuture.runAsync(() -> {
            quick.transitionTo(StageState.FLUSHING);
            quick.transitionTo(StageState.FINISHED);
        }).get(5, TimeUnit.SECONDS);
        assertThat(dag.readyStageEntities(java.util.Set.of(1, 2))).containsExactly(dag.findStage(3));
        assertThat(callback.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(dag.findStage(3).stateMachine().tryTransitionTo(StageState.SCHEDULING)).isTrue();
        for (int id : List.of(2, 3)) {
            var stage = dag.findStage(id).stateMachine();
            stage.transitionTo(StageState.RUNNING);
            stage.transitionTo(StageState.FLUSHING);
            stage.transitionTo(StageState.FINISHED);
        }
        assertThat(DAGDispatchEngine.readyDownstream(dag, java.util.Set.copyOf(roots)))
                .containsExactly(dag.findStage(4));
    }

    private static StageDAG graph(boolean twoPartitions) {
        var cluster = RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(new JavaTypeFactoryImpl()));
        var fragment = new PlanFragment(LogicalValues.createOneRow(cluster), -1L, -1L);
        if (!twoPartitions) {
            var node = new StageNode(1, fragment, 1, "OUTPUT", List.of());
            return StageDAG.fromNodes(List.of(node), Map.of(), List.of()).withStages(QUERY);
        }
        var root = new StageNode(1, fragment, 2, "COMPUTE", List.of());
        var output = new StageNode(2, fragment, 1, "OUTPUT", List.of());
        var edge = new StageEdge(1, 2, ShuffleType.SINGLETON, List.of(), "fixture-exchange",
                1, BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
        return StageDAG.fromNodes(List.of(root, output), Map.of(2, List.of(1)), List.of(edge)).withStages(QUERY);
    }

    private static final class Fixture implements AutoCloseable {
        final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal();
        final WorkerInfo worker = TestWorkerInfoBuilder.withMetrics("worker", "localhost", 8080, 8081,
                0, 0, MEMORY, 1);
        final AtomicInteger tenantLookups = new AtomicInteger();
        final AtomicInteger sends = new AtomicInteger();
        final AtomicReference<SubmitTaskRequest> request = new AtomicReference<>();
        final java.util.concurrent.CopyOnWriteArrayList<SubmitTaskRequest> requests =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        final CompletableFuture<DispatchResult> response = new CompletableFuture<>();
        final CompletableFuture<DispatchResult> secondResponse = new CompletableFuture<>();
        final CountDownLatch sent;
        final CountDownLatch ready = new CountDownLatch(1);
        final StageDAG dag;
        final DefaultWorkerSelector selector;
        final DAGDispatchEngine engine;
        final SubmitTaskRequest blocker;

        Fixture() { this(false); }

        Fixture(boolean twoPartitions) {
            sent = new CountDownLatch(twoPartitions ? 2 : 1);
            dag = graph(twoPartitions);
            var manager = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            manager.registerWorker(worker);
            selector = new DefaultWorkerSelector(manager, new TaskScheduler(new LoadBalancedStrategy(), tenant -> {
                tenantLookups.incrementAndGet();
                return Optional.empty();
            }), null, new SpillBudget(0), null, tracker::placementLoad,
                    tracker::preparedWorkerGrants, tracker::retainsWorkerGrant);
            tracker.openQueryIssuance(OTHER);
            tracker.openQueryIssuance(QUERY);
            journal.appendQueryEventSync(new QueryStateEvent(JournalEventContext.create(100, "coordinator"),
                    QUERY, "SELECT 1", "{}", "RUNNING"));
            var transport = transport();
            var prepared = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(
                    BLOCKER, OTHER, 0, 0, TaskKind.TASK_KIND_READ, new byte[]{1})
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("prepared")
                            .setCpuSlots(1).setNativeMemoryBytes(MEMORY)).build());
            blocker = transport.bindWorkerIdentity(prepared, worker);
            tracker.prepareTaskDispatch(blocker, worker);
            var context = new DAGDispatchContext(transport, tracker, null, null, 30, null, null,
                    PipelineConfig.DISABLED, null, null, journal, new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts(), new org.pangrova.coordinator.query.audit.QueryLineageCapture());
            engine = new DAGDispatchEngine(context, List.of(),
                    (fragment, sources, overrides, session, granularity) -> List.of(), null, null);
        }

        private TaskDispatcher transport() {
            return new TaskDispatcher() {
                @Override public DispatchResult dispatch(SubmitTaskRequest issued, WorkerInfo selected) {
                    throw new AssertionError("Expected normal asynchronous transport");
                }
                @Override public SubmitTaskRequest bindControlIdentity(SubmitTaskRequest original) {
                    var task = original.taskRequest();
                    return original.withBoundTask(task.toBuilder().setAttempt(task.getAttempt().toBuilder()
                            .setControlEpoch(1).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                    .setOwnerId("coordinator").setOwnerIncarnation("test").setFencingToken(1)))
                            .build());
                }
                @Override public CompletableFuture<DispatchResult> dispatchAsync(SubmitTaskRequest issued,
                        WorkerInfo selected) {
                    int ordinal = sends.getAndIncrement();
                    request.set(issued);
                    requests.add(issued);
                    sent.countDown();
                    return ordinal == 0 ? response : secondResponse;
                }
            };
        }

        CompletableFuture<DispatchResult> start(long timeoutMs) {
            var session = SourceFreeQueryFixture.session(QUERY);
            return engine.start(session, dag, new SqlCompiler(), selector, timeoutMs,
                    QueryExecutionScope.readOnly(session), ignored -> ready.countDown()).toCompletableFuture();
        }

        void requirePending() {
            assertThat(dag.findStage(1).stateMachine().getState()).isEqualTo(StageState.SCHEDULING);
            assertThat(tracker.outstandingMemoryGrants(worker).preparedBytes()).isEqualTo(MEMORY);
            assertThat(tracker.getTaskIds(QUERY)).isEmpty();
            assertThat(sends.get()).isZero();
        }

        void release() {
            tracker.unregisterUndispatchedTask(OTHER, BLOCKER);
        }

        void requireNeverIssued() {
            await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                assertThat(sends.get()).isZero();
                assertThat(tracker.getTaskIds(QUERY)).isEmpty();
                tracker.requireQueryExecutionDrained(QUERY);
            });
        }

        @Override public void close() {
            engine.clearQuery(QUERY);
            engine.close();
            journal.close();
        }
    }
}
