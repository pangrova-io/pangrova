package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.Any;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.runtime.DurableGenerationGraphs;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchContext;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts;
import org.pangrova.coordinator.query.execution.dispatch.dag.PipelineConfig;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExchangeDistribution;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;
import org.pangrova.generation.api.execution.CurrentGenerationAuthority;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedExecution;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExchangeDistribution;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.shuffle.api.capability.ShuffleCapabilityDescriptor;
import org.pangrova.shuffle.api.ShuffleLifecycleManager;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** The shared DAG really traverses a committed-window response and the ordinary source recheck. */
class DurableGenerationGraphLifecycleTest {
    private static final GenerationJobKey KEY = new GenerationJobKey("tenant", "job");
    private static final String SOURCE = "lake.raw.items";
    private static final Instant NOW = Instant.parse("2026-12-10T00:00:00Z");

    @Test
    void unsupportedSourceSettlesTheExactGraphAfterItsControlDetaches() {
        try (var fixture = new Fixture(new GenerationSourceUnsupportedException("no qualified materialized reader"))) {
            assertThat(fixture.graphs.resume(KEY, fixture.anchor)).isTrue();
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "cancel");
            assertThat(fixture.cancelReasons).containsExactly("no qualified materialized reader");
            assertThat(fixture.graphs.isActive(KEY)).isFalse();
        }
    }

    @Test
    void expiredSnapshotUsesTheSameTerminalGraphLifecycle() {
        var expired = new SnapshotExpiredException("1", "retained snapshot expired");
        try (var fixture = new Fixture(expired)) {
            assertThat(fixture.graphs.resume(KEY, fixture.anchor)).isTrue();
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "cancel");
            assertThat(fixture.cancelReasons).containsExactly(expired.getMessage());
            assertThat(fixture.graphs.isActive(KEY)).isFalse();
        }
    }

    @Test
    void asyncDenialRechecksTheOriginalOwnerOnlyAfterDetachingControl() {
        var denied = new AuthorizationDeniedException("source SELECT revoked");
        try (var fixture = new Fixture(new java.util.concurrent.CompletionException(
                new java.util.concurrent.ExecutionException(denied)))) {
            assertThat(fixture.graphs.resume(KEY, fixture.anchor)).isTrue();
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "recheck", "revoked");
            assertThat(fixture.cancelReasons).isEmpty();
            assertThat(fixture.graphs.isActive(KEY)).isFalse();
        }
    }

    @Test
    void synchronousReconciliationDenialDoesNotEscapeOrInvokeUnfencedCancellation() {
        try (var fixture = new Fixture(new IllegalStateException("no source window expected"))) {
            fixture.denyPreparation = true;
            assertThat(fixture.graphs.resume(KEY, fixture.anchor)).isTrue();
            assertThat(fixture.events).containsExactly("recheck", "revoked");
            assertThat(fixture.cancelReasons).isEmpty();
            assertThat(fixture.graphs.isActive(KEY)).isFalse();
        }
    }

    @Test
    void restoredAuthorityAndFailedRevocationWritesBothRespectTheBackoff() {
        try (var fixture = new Fixture(new AuthorizationDeniedException("source SELECT revoked"))) {
            fixture.authorityRestored = true;
            fixture.graphs.resume(KEY, fixture.anchor);
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "recheck");
            fixture.clock.now = NOW.plusSeconds(11);
            fixture.authorityRestored = false;
            fixture.storeAvailable = false;
            fixture.graphs.resume(KEY, fixture.anchor);
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).hasSize(10).doesNotContain("revoked");
            fixture.clock.now = NOW.plusSeconds(22);
            fixture.storeAvailable = true;
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).hasSize(16).endsWith("detach", "recheck", "revoked");
            assertThat(fixture.cancelReasons).isEmpty();
        }
    }

    @Test
    void opaqueFailureWithNestedDenialCannotRevokeTheGraph() {
        try (var fixture = new Fixture(new IllegalStateException("deployment unavailable",
                new AuthorizationDeniedException("unrelated provider")))) {
            fixture.graphs.resume(KEY, fixture.anchor);
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach");
            assertThat(fixture.cancelReasons).isEmpty();
        }
    }

    @Test
    void temporarilyUnavailableSourceEvidenceKeepsTheOriginalBoundedRetry() {
        try (var fixture = new Fixture(new GenerationSourceUnqualifiedException("source evidence pending"))) {
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach");
            assertThat(fixture.cancelReasons).isEmpty();
            assertThat(fixture.graphs.isActive(KEY)).isFalse();
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).hasSize(4);
            fixture.clock.now = NOW.plusSeconds(11);
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach",
                    "bind", "window", "source", "detach");
            assertThat(fixture.cancelReasons).isEmpty();
        }
    }

    @Test
    void failedTerminalStoreTransitionRetainsOrdinaryRetryRatherThanPretendingToCancel() {
        try (var fixture = new Fixture(new GenerationSourceUnsupportedException("no qualified materialized reader"))) {
            fixture.storeAvailable = false;
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "cancel");
            assertThat(fixture.cancelReasons).isEmpty();
            fixture.storeAvailable = true;
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).hasSize(5);
            fixture.clock.now = NOW.plusSeconds(11);
            fixture.graphs.resume(KEY, fixture.anchor);
            assertThat(fixture.events).containsExactly("bind", "window", "source", "detach", "cancel",
                    "bind", "window", "source", "detach", "cancel");
            assertThat(fixture.cancelReasons).containsExactly("no qualified materialized reader");
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now = NOW;

        @Override public Instant instant() { return now; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
    }

    private static final class Fixture implements AutoCloseable {
        private final List<String> events = new ArrayList<>();
        private final List<String> cancelReasons = new ArrayList<>();
        private final MutableClock clock = new MutableClock();
        private final ExecutionAnchor anchor = new ExecutionAnchor(KEY.executionId(), "coordinator",
                "incarnation", 1, NOW, NOW.plusSeconds(120));
        private final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal();
        private final DAGDispatchEngine engine;
        private final DurableGenerationGraphs graphs;
        private boolean storeAvailable = true;
        private boolean denyPreparation;
        private boolean authorityRestored;

        Fixture(RuntimeException sourceFailure) {
            var spec = GenerationDispatchSpecFactory.create(KEY.jobId(), graph(), KEY.tenantId(), "trainer",
                    DeferredAuthorizationScope.raw(new QualifiedTableName("lake", "raw", "items"), Set.of("id"),
                            new QualifiedTableName("lake", "training", "dataset")),
                    new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
            var job = new GenerationJob(KEY.tenantId(), KEY.jobId(), "training-dataset/test",
                    GenerationOutputTypeIds.TABULAR_EXPORT, "generation", SOURCE, "1",
                    org.pangrova.generation.api.enums.GenerationExecutionKind.EXPORT,
                    GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, "1", "a".repeat(64)),
                    GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/exports", "format", 1, 0,
                    "b".repeat(64), "writer", "", KEY.jobId(), 2, 0, GenerationJobState.RUNNING, 0, NOW, NOW, NOW);
            var authority = new CurrentGenerationAuthority() {
                @Override public GenerationDispatchSpec dispatchSpec() { return spec; }
                @Override public ExecutionAnchor executionAnchor() { return anchor; }
                @Override public Set<String> currentDirectRoles() { return Set.of("reader"); }
            };
            var worker = TestWorkerInfoBuilder.withMetrics("worker", "localhost", 8080, 8081,
                    0, 0, 128L * 1024 * 1024, 1);
            var tracker = new CoordinatorTaskTracker();
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            workers.registerWorker(worker);
            var store = testPort(GenerationStageExecutionStore.class, (name, args) -> switch (name) {
                case "prepareExecution" -> {
                    if (denyPreparation) throw new AuthorizationDeniedException("current role revoked");
                    yield new PreparedExecution(authority, job, List.of());
                }
                case "cancelRevokedExecution" -> recheckRevocation(args);
                case "prepareWindow" -> {
                    var window = (GenerationStageExecutionStore.PartitionWindow) args[0];
                    assertThat(window.job()).isEqualTo(KEY);
                    assertThat(window.anchor()).isEqualTo(anchor);
                    assertThat(window.stageId()).isEqualTo(1);
                    assertThat(window.firstPartition()).isZero();
                    assertThat(window.count()).isOne();
                    events.add("window");
                    var lease = new GenerationLease(KEY.tenantId(), KEY.jobId(), "page", 1, 0, 0,
                            GenerationPageKind.RELATIONAL_COMPUTE, List.of(), List.of(), 1, 1,
                            anchor.ownerId(), 1, NOW.plusSeconds(120), anchor);
                    var partition = new PreparedPartition(authority, job, lease, Map.of(), List.of(), List.of());
                    var request = SubmitTaskRequest.from(TaskRequest.newBuilder()
                            .setTaskKind(TaskKind.TASK_KIND_SHUFFLE_WRITE)
                            .setDeadlineEpochMs(NOW.plusSeconds(120).toEpochMilli())
                            .addSplits(DataSplit.newBuilder().setSourceId(SOURCE).setSourceSnapshot("1")).build());
                    yield List.of(new DurableStageRuntime.PreparedTask(partition, worker, request));
                }
                default -> throw new AssertionError("Unexpected store operation: " + name);
            });
            var jobs = testPort(GenerationJobStore.class, (name, args) -> switch (name) {
                case "findDispatchSpec" -> Optional.of(spec);
                case "cancelJob" -> cancelJob(args);
                default -> throw new AssertionError("Unexpected job operation: " + name);
            });
            var runtime = new DurableStageRuntime.Dependencies(store, workers,
                    new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty()), () -> 1,
                    Duration.ofMinutes(2), (task, request) -> unexpectedSend(), (task, ack) -> unexpectedSend(),
                    testPort(GenerationStageExchangeStore.class, (name, args) -> {
                        throw new AssertionError("Unexpected exchange operation: " + name);
                    }), new OtelExecutionTraceContextFactory(), tracker::placementLoad,
                    new DurableSourceReadPreparation(observed -> {
                        assertThat(observed).isEqualTo(job);
                        events.add("source");
                        throw sourceFailure;
                    }, clock, (observed, candidates) -> {
                        throw new AssertionError("Source recheck did not succeed");
                    }));
            var context = new DAGDispatchContext((request, selected) -> {
                unexpectedSend();
                return null;
            }, tracker, null, null, 30, null, null, PipelineConfig.DISABLED, shuffle(), null,
                    journal, new NativeReadReceiptPorts(), (query, source, connector, revision) -> {});
            engine = new DAGDispatchEngine(context, List.of(),
                    (fragment, sources, overrides, session, granularity) -> List.of(), null, null);
            graphs = new DurableGenerationGraphs(new DurableGenerationGraphs.Dependencies(
                    jobs, runtime, engine, Duration.ofSeconds(10)), clock);
        }

        private boolean recheckRevocation(Object[] args) {
            assertThat(args).containsExactly(KEY, anchor, clock.instant());
            assertThat(graphs.isActive(KEY)).isTrue();
            events.add("recheck");
            if (!storeAvailable) throw new IllegalStateException("database temporarily unavailable");
            if (authorityRestored) return false;
            events.add("revoked");
            return true;
        }

        private boolean cancelJob(Object[] args) {
            assertThat(args[0]).isEqualTo(KEY.tenantId());
            assertThat(args[1]).isEqualTo(KEY.jobId());
            assertThat(events.get(events.size() - 1)).isEqualTo("detach");
            assertThat(graphs.isActive(KEY)).isTrue();
            events.add("cancel");
            if (!storeAvailable) throw new IllegalStateException("database temporarily unavailable");
            cancelReasons.add((String) args[2]);
            return true;
        }

        private ShuffleLifecycleManager shuffle() {
            return (ShuffleLifecycleManager) Proxy.newProxyInstance(ShuffleLifecycleManager.class.getClassLoader(),
                    new Class<?>[]{ShuffleLifecycleManager.class, RecoverableShuffleControl.class},
                    (ignored, method, args) -> switch (method.getName()) {
                        case "capabilities" -> ShuffleCapabilityDescriptor.none();
                        case "bindDurableEvidence" -> {
                            assertThat(args[0]).isEqualTo(KEY.executionId());
                            events.add("bind");
                            yield null;
                        }
                        case "detachDurableControl" -> {
                            assertThat(args[0]).isEqualTo(KEY.executionId());
                            events.add("detach");
                            yield null;
                        }
                        default -> throw new AssertionError("Unexpected shuffle operation: " + method.getName());
                    });
        }

        private static void unexpectedSend() {
            throw new AssertionError("A source recheck without a usable source must not send a Worker task");
        }

        @Override public void close() {
            engine.close();
            journal.close();
        }
    }

    @FunctionalInterface
    private interface PortCall {
        Object invoke(String name, Object[] args);
    }

    private static <T> T testPort(Class<T> type, PortCall call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (ignored, method, args) -> call.invoke(method.getName(), args)));
    }

    @Test
    void temporalAdmissionUsesExactImmutableOriginalDurablePlanBytes() {
        var graph = graph();
        var stage = graph.requireStage(1);
        var prepared = new DurablePartitionRequest.StageRequestPlan(stage, graph.modelSnapshots());
        byte[] expected = java.util.Base64.getDecoder().decode(stage.planBase64());
        byte[] first = prepared.canonicalPlanBytes();
        assertThat(first).containsExactly(expected);
        first[0] ^= 1;
        assertThat(prepared.canonicalPlanBytes()).containsExactly(expected);
    }

    private static GenerationStageGraph graph() {
        var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder().setI64(
                        Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        Rel read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(
                ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "items")))).build();
        Rel producer = Rel.newBuilder().setExchange(ExchangeRel.newBuilder().setInput(read).setPartitionCount(1)
                .setRoundRobin(ExchangeRel.RoundRobin.newBuilder().setExact(true))).build();
        var input = ExchangeInputDetail.newBuilder().setPlanNodeId("input").setExchangeId("gather")
                .setUpstreamStageId(1).setDownstreamStageId(0).setPartitionCount(1)
                .setDistribution(ExchangeDistribution.EXCHANGE_DISTRIBUTION_SINGLETON)
                .setBatchSerde(BatchSerde.BATCH_SERDE_ARROW_BATCH).setRequireComplete(true).setOutputSchema(schema);
        Rel consumer = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setExchangeInput(input).build()))).build();
        byte[] output = plan(consumer);
        var binding = OperatorBinding.newBuilder().setPlanNodeId("export")
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef()).build();
        var template = GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(output, List.of(binding)), List.of());
        return new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(GenerationStageGraph.StagePlan.of(1, 1, GenerationPageKind.RELATIONAL_COMPUTE, plan(producer),
                                GenerationStageTemplate.of(new byte[0], List.of(), List.of()), List.of(),
                                List.of("id"), false),
                        GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION, output,
                                template, List.of(), List.of("id"), true)),
                List.of(new GenerationStageGraph.Exchange("gather", 1, 0,
                        GenerationExchangeDistribution.SINGLETON, List.of(), 1,
                        "BATCH_SERDE_ARROW_BATCH", true)), List.of());
    }

    private static byte[] plan(Rel input) {
        return Plan.newBuilder().setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(input).addNames("id")))
                .build().toByteArray();
    }
}
