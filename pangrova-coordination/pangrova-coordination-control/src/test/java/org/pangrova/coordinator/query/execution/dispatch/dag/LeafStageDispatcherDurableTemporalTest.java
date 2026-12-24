package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.Any;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.ExtensionMultiRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExchangeDistribution;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.exchange.GenerationExchangeRegistration;
import org.pangrova.generation.api.execution.CurrentGenerationAuthority;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.codec.execution.GenerationStageGraphCodec;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedExecution;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.TemporalResourceAdmission;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.ExchangeDistribution;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ShufflePersistenceMode;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TemporalMatchDetail;
import org.pangrova.protocol.v2.TemporalMatchKey;
import org.pangrova.protocol.v2.TemporalMatchMode;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.shuffle.api.ShuffleAccess;
import org.pangrova.shuffle.api.ShuffleHandle;
import org.pangrova.shuffle.api.ShuffleServerEndpoint;
import org.pangrova.shuffle.api.ShuffleServiceAddress;
import org.pangrova.shuffle.api.descriptor.ShuffleProviderDescriptor;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual durable dispatcher with a frozen ASOF V2 stage and original partition preparation. */
class LeafStageDispatcherDurableTemporalTest {
    private static final GenerationJobKey KEY = new GenerationJobKey("tenant", "temporal");
    private static final String SOURCE = "lake.raw.items";
    private static final String OBSERVATIONS = "lake.raw.observations";
    private static final long EPOCH = 7;
    private static final long MEMORY = 32L << 20;
    private static final long SPILL = 64L << 20;
    private static final List<String> OUTPUT = List.of(
            "episode", "frame_ns", "obs_episode", "obs_ns", "seq", "observation");

    @Test
    void completeRemotePublicationIssuanceUsesTheExactFrozenTemporalPlan() throws Exception {
        try (var fixture = new Fixture(true, false, true, SPILL)) {
            var dispatch = fixture.prepare().get();
            assertThat(dispatch).hasSize(1);
            var issued = dispatch.get(0);
            assertThat(issued.future().join().taskId())
                    .isEqualTo(issued.request().taskRequest().getAttempt().getTaskId());
            assertThat(fixture.events).containsExactly("window", "journal", "beforeSend", "transport", "dispatched");
            assertThat(issued.request()).isEqualTo(fixture.sent);
            var task = issued.request().taskRequest();
            assertThat(task.getSubstraitPlan().toByteArray()).isEqualTo(fixture.planBytes());
            assertThat(TemporalResourceAdmission.sections(SubstraitPlanCodec.parse(task.getSubstraitPlan())))
                    .containsExactly(detail());
            assertThat(task.getTaskKind()).isEqualTo(TaskKind.TASK_KIND_SHUFFLE_WRITE);
            assertThat(task.getAttempt().getQueryOrJobId()).isEqualTo(KEY.executionId());
            assertThat(task.getAttempt().getStageId()).isOne();
            assertThat(task.getAttempt().getPartitionId()).isZero();
            assertThat(task.getAttempt().getPlanEpoch()).isEqualTo(EPOCH);
            assertThat(task.getAttempt().getAttemptId()).isOne();
            assertThat(task.getAttempt().getFencingToken()).isOne();
            assertThat(task.getAttempt().hasWorkerExecutionIdentity()).isTrue();
            assertThat(task.getAttempt().getExecutionOwner().getOwnerId()).isEqualTo("coordinator");
            assertThat(task.getAttempt().getExecutionOwner().getOwnerIncarnation()).isEqualTo("incarnation");
            assertThat(task.getAttempt().getExecutionOwner().getFencingToken()).isOne();
            assertThat(task.getExecutionOptions().getShuffle().getPersistenceMode())
                    .isEqualTo(ShufflePersistenceMode.SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE);
            assertThat(task.getExecutionOptions().getShuffle().getExecutionBinding().getShuffleId())
                    .isEqualTo("original-allocation");
            assertThat(task.getResourceGrant().getNativeMemoryBytes()).isEqualTo(24L << 20);
            assertThat(task.getResourceGrant().getShuffleBufferBytes()).isEqualTo(8L << 20);
            assertThat(task.getResourceGrant().getSpillBytes()).isEqualTo(SPILL);
            TemporalResourceAdmission.requireTask(task);
        }
    }

    @Test
    void missingRemotePublicationIsDeniedBeforeAnyPartitionClaimOrIssuance() {
        rejectsPublication(false, false, true);
    }

    @Test
    void localPublicationIsDeniedBeforeAnyPartitionClaimOrIssuance() {
        rejectsPublication(true, true, true);
    }

    @Test
    void incompleteEdgeIsDeniedBeforeAnyPartitionClaimOrIssuance() {
        // The persisted graph itself refuses a streaming durable edge. Also exercise
        // the dispatcher boundary if a runtime edge no longer matches that frozen graph.
        assertThatThrownBy(() -> graph(false)).hasMessageContaining("Invalid durable Native exchange contract");
        rejectsPublication(true, false, false);
    }

    private static void rejectsPublication(boolean remote, boolean local, boolean complete) {
        try (var fixture = new Fixture(remote, local, complete, SPILL)) {
            assertThatThrownBy(fixture::prepare).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("original complete externally published Shuffle");
            assertThat(fixture.events).isEmpty();
            assertThat(fixture.tracker.getTaskIds(KEY.executionId())).isEmpty();
        }
    }

    @Test
    void insufficientResourceGrantIsDeniedBeforeIssuanceDespiteCompleteRemotePublication() {
        try (var fixture = new Fixture(true, false, true, (56L << 20) - 1)) {
            var dispatch = fixture.prepare();
            assertThatThrownBy(dispatch::get).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("admitted Native memory and spill grant");
            assertThat(fixture.events).containsExactly("window");
            assertThat(fixture.tracker.getTaskIds(KEY.executionId())).isEmpty();
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final List<String> events = new ArrayList<>();
        private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        private final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal();
        private final DurableStageRuntime runtime;
        private final LeafStageDispatcher dispatcher;
        private final StageDAG dag;
        private SubmitTaskRequest sent;

        Fixture(boolean remote, boolean local, boolean complete, long spill) {
            Instant now = Instant.now();
            var anchor = new ExecutionAnchor(KEY.executionId(), "coordinator", "incarnation", 1,
                    now.minusSeconds(1), now.plusSeconds(120));
            var graph = graph(true);
            var spec = GenerationDispatchSpecFactory.create(KEY.jobId(), graph, KEY.tenantId(), "trainer",
                    authorization(),
                    new GenerationDispatchSpec.ResourceGrant(MEMORY, 1, spill, 60_000));
            var job = new GenerationJob(KEY.tenantId(), KEY.jobId(), "training-dataset/test",
                    GenerationOutputTypeIds.TABULAR_EXPORT, "generation", SOURCE, "1",
                    GenerationExecutionKind.EXPORT,
                    GenerationDependencySet.sourceSnapshotsWithOutputSchema(Map.of(SOURCE, "1", OBSERVATIONS, "2"),
                            Sha256Digests.sha256Hex(
                                    schema(OUTPUT.toArray(String[]::new)).toByteArray())),
                    GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/exports", "format", 1, 0,
                    "b".repeat(64), "writer", "", KEY.jobId(), 2, 0, GenerationJobState.RUNNING, 0, now, now, now);
            var authority = new CurrentGenerationAuthority() {
                @Override public GenerationDispatchSpec dispatchSpec() { return spec; }
                @Override public ExecutionAnchor executionAnchor() { return anchor; }
                @Override public Set<String> currentDirectRoles() { return Set.of("reader"); }
            };
            var registration = registration(graph, anchor);
            var exchanges = List.of(new GenerationStageExchangeStore.ExchangeEvidence(registration, Optional.empty()));
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            var worker = TestWorkerInfoBuilder.withMetrics("worker", "localhost", 8080, 8081,
                    0, 0, 128L << 20, 1);
            workers.registerWorker(worker);
            var lease = new GenerationLease(KEY.tenantId(), KEY.jobId(), "page", 1, 0, 0,
                    GenerationPageKind.RELATIONAL_COMPUTE, List.of(), List.of(), 1, 1,
                    anchor.ownerId(), 1, anchor.expiresAt(), anchor);
            var evidence = new PreparedPartition(authority, job, lease, Map.of(), List.of(), exchanges);
            runtime = new DurableStageRuntime(new PreparedExecution(authority, job, exchanges),
                    new DurableStageRuntime.Dependencies(
                            store(anchor, evidence), workers,
                            new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty()),
                            () -> 1, Duration.ofMinutes(2),
                            (task, bound) -> {
                                assertThat(task.evidence()).isEqualTo(evidence);
                                assertThat(tracker.getTaskRequest(bound.taskRequest().getAttempt().getTaskId()))
                                        .isEqualTo(bound);
                                events.add("beforeSend");
                            }, (task, ack) -> {
                                assertThat(ack.join().taskId())
                                        .isEqualTo(task.request().taskRequest().getAttempt().getTaskId());
                                events.add("dispatched");
                            }, testPort(GenerationStageExchangeStore.class, (name, args) -> {
                                throw new AssertionError("Unexpected exchange operation: " + name);
                            }), new OtelExecutionTraceContextFactory(), tracker::placementLoad,
                            new DurableSourceReadPreparation(observed -> {
                                throw new AssertionError("Empty original allocation must not reopen a provider");
                            }, Clock.systemUTC(), (observed, candidates) -> {
                                throw new AssertionError("Empty original allocation has no physical receipt");
                            })));
            var frozenDag = runtime.dag();
            if (complete) {
                dag = frozenDag;
            } else {
                var edge = frozenDag.findDownstreamEdge(1);
                dag = StageDAG.create(frozenDag.stageEntities(), frozenDag.stages(), frozenDag.edges(),
                        List.of(new StageEdge(edge.upstreamStageId(), edge.downstreamStageId(), edge.shuffleType(),
                                edge.distributionKeys(), edge.exchangeId(), edge.partitionCount(),
                                edge.batchSerde(), false)));
            }
            var grant = new ShuffleAccess(new byte[]{1}, anchor.expiresAt().toEpochMilli());
            var endpoint = new ShuffleServerEndpoint("shuffle", 9443, 0, 1, "shuffle");
            dag.findStage(1).bindShuffleAllocation(new ShuffleHandle(registration.shuffleId(), List.of(endpoint),
                    new ShuffleServiceAddress("shuffle", 9443, "shuffle"), grant, grant, grant, grant, 1,
                    HexFormat.of().parseHex(registration.producerSetSha256())), EPOCH);
            TaskDispatcher transport = (request, selected) -> {
                assertThat(selected).isEqualTo(worker);
                assertThat(events).containsExactly("window", "journal", "beforeSend");
                sent = request;
                events.add("transport");
                return new DispatchResult(selected.host(), request.taskRequest().getAttempt().getTaskId(), null);
            };
            var journalPort = testPort(QueryStateJournal.class, (name, args) -> {
                if (!name.equals("appendTaskIssuancesSync")) throw new AssertionError(name);
                @SuppressWarnings("unchecked")
                var issuance = (List<org.pangrova.query.api.journal.TaskStateEvent>) args[0];
                assertThat(issuance).hasSize(1);
                journal.appendTaskIssuancesSync(issuance);
                events.add("journal");
                return null;
            });
            dispatcher = new LeafStageDispatcher(transport, journalPort, 30,
                    new DispatchCanceller(transport, tracker), null,
                    new LeafStageDispatcher.LeafDispatchOptions(null, local,
                            (id, address, endpoints, count) -> {
                                assertThat(id).isEqualTo(registration.shuffleId());
                                assertThat(count).isOne();
                                return registration.descriptor();
                            }, remote, UnaryOperator.identity()));
        }

        byte[] planBytes() {
            return runtime.control().authority().dispatchSpec().stageGraph().requireStage(1).planBytes();
        }

        Supplier<List<DAGDispatchEngine.PartitionDispatch>> prepare() {
            var node = dag.findStageNode(1);
            return dispatcher.prepareLeafDispatch(new LeafStageDispatcher.LeafDispatch(
                    runtime.control(), node, null, List.of(), null, dag, List.of(), null, false,
                    EPOCH, runtime, List.of(), Optional.empty(), Optional.empty()),
                    runtime.prepareRequestPlan(node), false);
        }

        private GenerationStageExecutionStore store(ExecutionAnchor anchor, PreparedPartition evidence) {
            return testPort(GenerationStageExecutionStore.class, (name, args) -> {
                if (!name.equals("prepareWindow")) throw new AssertionError(name);
                var window = (GenerationStageExecutionStore.PartitionWindow) args[0];
                assertThat(window.job()).isEqualTo(KEY);
                assertThat(window.anchor()).isEqualTo(anchor);
                assertThat(window.stageId()).isOne();
                assertThat(window.firstPartition()).isZero();
                assertThat(window.count()).isOne();
                events.add("window");
                // The test port supplies the original selected partition, not a handcrafted request.
                @SuppressWarnings("unchecked")
                var prepare = (Function<PreparedPartition, DurableStageRuntime.WindowPartition>) args[2];
                return List.of(prepare.apply(evidence));
            });
        }

        @Override public void close() {
            journal.close();
        }
    }

    private static DeferredAuthorizationScope authorization() {
        var target = new QualifiedTableName("lake", "training", "dataset");
        var reference = DeferredAuthorizationScope.raw(new QualifiedTableName("lake", "raw", "items"),
                Set.of("episode", "frame_ns"), target);
        var observation = DeferredAuthorizationScope.raw(new QualifiedTableName("lake", "raw", "observations"),
                Set.of("obs_episode", "obs_ns", "seq", "observation"), target);
        return new DeferredAuthorizationScope(List.of(reference.permissions().get(0),
                observation.permissions().get(0), reference.permissions().get(1)), Optional.empty());
    }

    private static GenerationExchangeRegistration registration(GenerationStageGraph graph, ExecutionAnchor anchor) {
        return new GenerationExchangeRegistration("gather", KEY.executionId(), "original-allocation", 1,
                EPOCH, GenerationStageGraphCodec.sha256(graph), graph.requireStage(1).planSha256(), "1", 1,
                HexFormat.of().formatHex(ShuffleProducerSetChecksum.forContiguousPartitions(KEY.executionId(),
                        1, EPOCH, 1)), 1, ShuffleProviderDescriptor.of("test", 1, new byte[]{1, 2, 3}),
                GenerationExecutionOwner.from(anchor));
    }

    private static TemporalMatchDetail detail() {
        return TemporalMatchDetail.newBuilder().setPlanNodeId("asof-node")
                .addGroupKeys(TemporalMatchKey.newBuilder().setReferenceOrdinal(0).setObservationOrdinal(0))
                .setReferenceTimeOrdinal(1).setObservationTimeOrdinal(1)
                .setObservationSequenceOrdinal(2).setObservationIdOrdinal(3)
                .setMode(TemporalMatchMode.TEMPORAL_MATCH_MODE_AT_OR_BEFORE).setToleranceNs(0)
                .setMaxInputRows(70_000).setMaxInputBytes(80L << 20).build();
    }

    private static GenerationStageGraph graph(boolean complete) {
        var match = Rel.newBuilder().setExtensionMulti(ExtensionMultiRel.newBuilder()
                .addInputs(read("items", "episode", "frame_ns"))
                .addInputs(read("observations", "obs_episode", "obs_ns", "seq", "observation"))
                .setDetail(Any.pack(RelationDetailEnvelope.newBuilder().setSchemaVersion(2)
                        .setTemporalMatch(detail()).build()))).build();
        Rel producer = Rel.newBuilder().setExchange(ExchangeRel.newBuilder().setInput(match).setPartitionCount(1)
                .setRoundRobin(ExchangeRel.RoundRobin.newBuilder().setExact(true))).build();
        var input = ExchangeInputDetail.newBuilder().setPlanNodeId("input").setExchangeId("gather")
                .setUpstreamStageId(1).setDownstreamStageId(0).setPartitionCount(1)
                .setDistribution(ExchangeDistribution.EXCHANGE_DISTRIBUTION_SINGLETON)
                .setBatchSerde(BatchSerde.BATCH_SERDE_ARROW_BATCH).setRequireComplete(complete)
                .setOutputSchema(schema(OUTPUT.toArray(String[]::new)));
        Rel consumer = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setExchangeInput(input).build()))).build();
        byte[] output = plan(consumer);
        var binding = OperatorBinding.newBuilder().setPlanNodeId("export")
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef()).build();
        var template = GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(output, List.of(binding)), List.of());
        return new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(GenerationStageGraph.StagePlan.of(1, 1, GenerationPageKind.RELATIONAL_COMPUTE, plan(producer),
                                GenerationStageTemplate.of(new byte[0], List.of(), List.of()),
                                List.of(SOURCE, OBSERVATIONS), OUTPUT, false),
                        GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION, output,
                                template, List.of(), OUTPUT, true)),
                List.of(new GenerationStageGraph.Exchange("gather", 1, 0,
                        GenerationExchangeDistribution.SINGLETON, List.of(), 1,
                        "BATCH_SERDE_ARROW_BATCH", complete)), List.of());
    }

    private static NamedStruct schema(String... names) {
        var structure = Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        for (String name : names) {
            structure.addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
        }
        return NamedStruct.newBuilder().addAllNames(List.of(names)).setStruct(structure).build();
    }

    private static Rel read(String table, String... names) {
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema(names))
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", table)))).build();
    }

    private static byte[] plan(Rel input) {
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(input).addAllNames(OUTPUT)))
                .build().toByteArray();
    }

    @FunctionalInterface
    private interface PortCall {
        Object invoke(String name, Object[] args);
    }

    private static <T> T testPort(Class<T> type, PortCall call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (ignored, method, args) -> call.invoke(method.getName(), args)));
    }
}
