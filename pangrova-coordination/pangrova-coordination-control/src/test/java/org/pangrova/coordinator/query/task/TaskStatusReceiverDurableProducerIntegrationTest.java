package org.pangrova.coordinator.query.task;

import org.pangrova.generation.api.enums.GenerationExchangeDistribution;

import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.shuffle.api.descriptor.ShuffleProviderDescriptor;
import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.query.api.enums.StageState;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;

import com.google.protobuf.CodedOutputStream;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.query.api.stage.StageCompletionCallback;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurablePartitionRequest;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.TaskTerminalRegistry;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.generation.api.exchange.GenerationExchangeFinalization;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.codec.execution.GenerationExchangeEvidenceCodec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.generation.DurableStageShuffleEvidence;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;
import org.pangrova.generation.api.exception.GenerationExecutionOwnerLostException;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.rest.config.ShuffleConfig;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.shuffle.api.ShuffleAccess;
import org.pangrova.shuffle.api.ShuffleHandle;
import org.pangrova.shuffle.api.ShuffleServerEndpoint;
import org.pangrova.shuffle.api.ShuffleServiceAddress;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;

import javax.sql.DataSource;
import java.io.ByteArrayOutputStream;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL authority/page commits feeding the ordinary task-to-stage lifecycle. */
class TaskStatusReceiverDurableProducerIntegrationTest {
    private static final GenerationJobKey KEY = new GenerationJobKey("report-tenant", "report-job");
    private static final String TASK = "producer-task";
    private DataSource dataSource;
    private PostgresGenerationJobStore builds;
    private GenerationStageExecutionStore stages;
    private CoordinatorGenerationExecutionFixtures executions;
    private ExecutionAnchor anchor;
    private GenerationLease lease;
    private GenerationDispatchSpec spec;
    private CoordinatorTaskTracker tracker;
    private QueryManager queries;
    private TaskStatusReceiver receiver;
    private Stage producer;
    private SubmitTaskRequest request;
    private final AtomicBoolean committedAtStageFinish = new AtomicBoolean();

    @BeforeEach
    void setUp() throws Exception {
        dataSource = SharedPostgresContainer.migratedDataSource("durable_native_report");
        builds = ModelAuthorityFixtures.artifacts().builds(dataSource);
        stages = ModelAuthorityFixtures.artifacts().stages(dataSource);
        executions = new CoordinatorGenerationExecutionFixtures(dataSource);
        spec = specification();
        GenerationAuthorityFixtures.provision(dataSource, KEY.tenantId(), spec.principal(), spec.authorizationScope());
        builds.createJob(job(), spec, List.of(
                new GenerationPage(KEY.jobId(), "producer-0", 1, 0, 0,
                        GenerationPageKind.RELATIONAL_COMPUTE, List.of(), List.of(), 3),
                new GenerationPage(KEY.jobId(), "terminal-0", 0, 0, 1,
                        GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        anchor = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "report-coordinator", 8);
        registerExchange();
        lease = stages.preparePartition(claim(1, 0), value -> value.lease()).orElseThrow();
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
                committedAtStageFinish.set(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages() == 1);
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
        installStatementCounters();
        long before = executionRouteReads();
        var exchangeBefore = exchangeReads();
        String exactRegistration = "WITH exact_registration_edge AS MATERIALIZED%";
        long exactRegistrationBefore = statementReads(exactRegistration);
        String jobLock = "SELECT * FROM artifact_build_jobs WHERE tenant_id=%FOR UPDATE";
        String specs = "SELECT * FROM artifact_build_dispatch_specs%";
        String roles = "SELECT assignment.role_name FROM pangrova_user_roles assignment%";
        long lockedJobsBefore = statementReads(jobLock);
        long specsBefore = statementReads(specs);
        long rolesBefore = statementReads(roles);
        var delivery = org.pangrova.protocol.http.TaskStatusDelivery.newBuilder()
                .setRole(org.pangrova.protocol.http.TaskRole.TASK_ROLE_COMPUTE)
                .setWorkerId("worker-1").setSequence(1).setTimestampMs(System.currentTimeMillis())
                .setTerminalReport(com.google.protobuf.ByteString.copyFrom(original)).build();
        var received = org.pangrova.protocol.rest.task.TaskStatusWire.decode(delivery.toByteArray());
        assertThat(received.terminalEvidence().bytes()).isEqualTo(delivery.getTerminalReport());
        assertThat(receiver.onTaskStatus(received)).isTrue();
        assertThat(executionRouteReads() - before).as("durable execution route SELECTs").isEqualTo(3);
        assertThat(exchangeReads().since(exchangeBefore)).as("batch exchange evidence SELECTs")
                .isEqualTo(new ExchangeReads(0, 0, 0, 0, 0));
        assertThat(statementReads(exactRegistration) - exactRegistrationBefore)
                .as("producer allocation reads").isOne();
        assertThat(statementReads(jobLock) - lockedJobsBefore).as("locked job reads").isOne();
        assertThat(statementReads(specs) - specsBefore).as("dispatch contract reads").isOne();
        assertThat(statementReads(roles) - rolesBefore).as("current direct role reads").isOne();
        assertThat(committedAtStageFinish).isTrue();
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.FINISHED);
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.FINISHED);
        assertThat(queries.getQueryState(KEY.executionId())).isEmpty();
        assertThat(stages.preparePartition(claim(0, 1), value -> value.lease())).isEmpty();
        assertStoredReport(original);
    }

    private void assertStoredReport(byte[] original) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT report_bytes,report_sha256 FROM artifact_build_pages WHERE tenant_id=? AND job_id=? AND page_id=?")) {
            statement.setString(1, KEY.tenantId());
            statement.setString(2, KEY.jobId());
            statement.setString(3, lease.pageId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBytes(1)).isEqualTo(original);
                assertThat(rows.getString(2)).isEqualTo(Sha256Digests.sha256Hex(original));
            }
        }
    }

    @Test
    void runningDurableProducerDoesNotNeedAnExecutionRouteRead() throws Exception {
        installStatementCounters();
        var attempt = request.taskRequest().getAttempt();
        byte[] bytes = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_RUNNING)
                .setCoverage(CoverageReport.newBuilder().setExpectedWorkUnits(1))
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE).build().toByteArray();
        var report = new TaskStatusReport(TASK, KEY.executionId(), 1, 0, "COMPUTE", "worker-1", "RUNNING",
                null, null, null, 1, System.currentTimeMillis(), null, null, TaskAttemptDescriptor.from(attempt), bytes);
        long before = executionRouteReads();
        assertThat(receiver.onTaskStatus(report)).isTrue();
        assertThat(executionRouteReads() - before).as("durable execution route SELECTs").isZero();
        assertThat(tracker.getTaskState(KEY.executionId(), TASK))
                .isEqualTo(org.pangrova.coordinator.enums.ScheduledTaskState.RUNNING);
    }

    @Test
    void preparesExactStageWindowsWithOneAuthorityAndOneLockedPageReadEach() throws Exception {
        var key = new GenerationJobKey(KEY.tenantId(), "progress-windows");
        int partitions = 20;
        var owner = createWideJob(key, partitions);
        installStatementCounters();
        String pageLookup = "SELECT * FROM artifact_build_pages%stage_id=%partition_id%FOR UPDATE";
        long beforePage = statementReads(pageLookup);
        long beforeExchange = exchangeReads().combined();
        long beforeAuthority = executionRouteReads();
        String publicationLock = "SELECT pg_advisory_xact_lock_shared(%";
        long beforePublication = statementReads(publicationLock);
        String roleLookup = "SELECT assignment.role_name FROM pangrova_user_roles assignment%";
        long beforeRoles = statementReads(roleLookup);
        var prepared = new java.util.ArrayList<GenerationLease>();
        int window = GenerationStageExecutionStore.PARTITION_WINDOW;
        for (int first = 0; first < partitions; first += window) {
            prepared.addAll(prepareRootWindow(key, owner, first, Math.min(window, partitions - first)));
        }
        assertThat(prepared).extracting(GenerationLease::pageOrdinal)
                .containsExactlyElementsOf(java.util.stream.IntStream.range(0, partitions).boxed().toList());
        assertThat(prepared).allSatisfy(page -> {
            assertThat(page.kind()).isEqualTo(GenerationPageKind.RELATIONAL_COMPUTE);
            assertThat(page.attemptId()).isZero();
        });
        assertThat(statementReads(pageLookup) - beforePage).as("exact page reads").isEqualTo(3);
        assertThat(exchangeReads().combined() - beforeExchange).as("barrier evidence reads").isEqualTo(3);
        assertThat(executionRouteReads() - beforeAuthority).as("execution route reads").isEqualTo(3);
        assertThat(statementReads(publicationLock) - beforePublication)
                .as("publication lock requests across three windows").isEqualTo(6);
        assertThat(statementReads(roleLookup) - beforeRoles)
                .as("direct policy role reads across three windows").isEqualTo(3);
        assertThatThrownBy(() -> prepareRootWindow(key, owner, 0, window + 1))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("partition window");
        assertThatThrownBy(() -> prepareRootWindow(key, owner, partitions - 1, 2))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("physical stage cohort");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "DELETE FROM artifact_build_pages WHERE tenant_id=? AND job_id=? AND stage_id=1 AND partition_id=6")) {
            statement.setString(1, key.tenantId());
            statement.setString(2, key.jobId());
            assertThat(statement.executeUpdate()).isOne();
        }
        assertThatThrownBy(() -> prepareRootWindow(key, owner, 0, window))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact stage partitions");
    }

    private List<GenerationLease> prepareRootWindow(GenerationJobKey key, ExecutionAnchor owner, int first, int count) {
        var window = new GenerationStageExecutionStore.PartitionWindow(
                key, owner, 1, first, count, 8, Duration.ofMinutes(1), Instant.now());
        return stages.prepareWindow(window,
                (partition, winner) -> { throw new AssertionError("Expected an unissued test partition"); },
                evidence -> evidence.lease());
    }

    @Test
    void claimsEightPartitionsWithOneAuthorityBarrierAndExactPageRead() throws Exception {
        int window = GenerationStageExecutionStore.PARTITION_WINDOW;
        var key = new GenerationJobKey(KEY.tenantId(), "batched-page-claims");
        var owner = createWideJob(key, window * 2);
        installStatementCounters();

        var selectionSql = "WITH requested(partition_id, page_ordinal) AS (%artifact_build_pages%";
        var startedSql = "UPDATE artifact_build_jobs SET state=$% WHERE tenant_id=%AND state=$%";
        var splitSql = "SELECT page_id,source_object_id,split_bytes,split_sha256%FROM artifact_build_page_sources%";
        var dependenciesSql = "SELECT page_id,dependency_page_id%FROM artifact_build_page_dependencies%";
        var former = partitionClaims(key, owner, 0, window);
        long exchangeBefore = exchangeReads().combined();
        long authorityBefore = executionRouteReads();
        long selectionBefore = statementReads(selectionSql);
        long startedBefore = statementReads(startedSql);
        long splitBefore = statementReads(splitSql);
        long dependenciesBefore = statementReads(dependenciesSql);
        for (var claim : former) stages.preparePartition(claim, prepared -> prepared.lease()).orElseThrow();
        assertThat(exchangeReads().combined() - exchangeBefore).isEqualTo(window);
        assertThat(executionRouteReads() - authorityBefore).isEqualTo(window);
        assertThat(statementReads(selectionSql) - selectionBefore).isEqualTo(window);
        assertThat(statementReads(startedSql) - startedBefore).as("initial job transition").isOne();
        assertThat(statementReads(splitSql) - splitBefore).isEqualTo(window);
        assertThat(statementReads(dependenciesSql) - dependenciesBefore).isZero();

        var claims = partitionClaims(key, owner, window, window);
        exchangeBefore = exchangeReads().combined();
        authorityBefore = executionRouteReads();
        selectionBefore = statementReads(selectionSql);
        startedBefore = statementReads(startedSql);
        splitBefore = statementReads(splitSql);
        dependenciesBefore = statementReads(dependenciesSql);
        var leased = stages.preparePartitions(claims, prepared -> prepared.lease());
        assertThat(leased).extracting(GenerationLease::partitionId)
                .containsExactlyElementsOf(claims.stream().map(GenerationStageExecutionStore.PartitionClaim::partitionId).toList());
        assertThat(leased).allSatisfy(claimedLease -> {
            assertThat(claimedLease.attemptId()).isZero();
            assertThat(claimedLease.executionAnchor()).isEqualTo(owner);
        });
        assertThat(exchangeReads().combined() - exchangeBefore).as("locked exchange evidence reads").isOne();
        assertThat(executionRouteReads() - authorityBefore).as("execution authority reads").isOne();
        assertThat(statementReads(selectionSql) - selectionBefore).as("exact page cohort reads").isOne();
        assertThat(statementReads(startedSql) - startedBefore).as("updates for an already running job").isZero();
        assertThat(statementReads(splitSql) - splitBefore).as("page source reads").isOne();
        assertThat(statementReads(dependenciesSql) - dependenciesBefore).as("page dependency reads").isZero();

        try (var connection = dataSource.getConnection()) {
            try (var sql = connection.prepareStatement("""
                    SELECT count(*) FROM artifact_build_page_dependencies WHERE tenant_id=? AND job_id=?
                    """)) {
                sql.setString(1, key.tenantId());
                sql.setString(2, key.jobId());
                try (var rows = sql.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isZero();
                }
            }
        }
    }

    @Test
    void durablePlacementAccountsForFrozenScanBytesBeforeIssuingAWholeWindow() throws Exception {
        int window = GenerationStageExecutionStore.PARTITION_WINDOW;
        int partitions = window + 2;
        var key = new GenerationJobKey(KEY.tenantId(), "weighted-durable-placement");
        var placementSpec = specification(key, partitions, placementProducerPlan());
        var pages = new java.util.ArrayList<GenerationPage>();
        for (int partition = 0; partition < partitions; partition++) {
            var split = placementSplit(partition, (partition == 0 ? 128L : 1L) * 1024 * 1024);
            pages.add(new GenerationPage(key.jobId(), "producer-" + partition, 1, partition, partition,
                    GenerationPageKind.RELATIONAL_COMPUTE, List.of(split), List.of(), 3));
        }
        pages.add(new GenerationPage(key.jobId(), "terminal-0", 0, 0, partitions,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3));
        builds.createJob(job(key, pages.size()), placementSpec, pages);
        var owner = executions.takeOwnership(key.tenantId(), key.jobId(), "report-coordinator", 8);
        var access = placementExchange(key, placementSpec, owner, partitions);

        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        var preferred = TestWorkerInfoBuilder.active("placement-preferred", "localhost", 8080, 8081);
        var alternate = TestWorkerInfoBuilder.withMetrics("placement-alternate", "localhost", 8082, 8083,
                0.25, 0, 1024L * 1024 * 1024, 1);
        workers.registerWorker(preferred);
        workers.registerWorker(alternate);
        workers.registerWorker(TestWorkerInfoBuilder.withMetrics("placement-too-small", "localhost", 8084, 8085,
                0, 0, 1, 1));
        var runtime = runtime(key, owner, workers);
        var plan = new DurablePartitionRequest.StageRequestPlan(placementSpec.stageGraph().requireStage(1), List.of());
        installStatementCounters();
        long before = executionRouteReads();

        var bound = runtime.bindStageWindows(1, plan, partition -> access);
        var prepared = bound.prepare(0, window, Instant.now()).stream()
                .map(DurableStageRuntime.PreparedTask.class::cast).toList();

        assertThat(executionRouteReads() - before).as("authority reads for the whole cohort").isOne();
        assertThat(prepared).extracting(value -> value.lease().partitionId())
                .containsExactlyElementsOf(java.util.stream.IntStream.range(0, window).boxed().toList());
        assertThat(prepared).allSatisfy(value -> {
            var grant = value.request().taskRequest().getResourceGrant();
            assertThat(grant.getShuffleBufferBytes()).isPositive();
            assertThat(grant.getNativeMemoryBytes()).isPositive();
            assertThat(grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes())
                    .isEqualTo(placementSpec.maxMemoryBytes());
        });
        var workersByPartition = new java.util.ArrayList<String>();
        workersByPartition.add(preferred.workerId());
        workersByPartition.addAll(java.util.Collections.nCopies(window - 1, alternate.workerId()));
        assertThat(prepared).extracting(value -> value.worker().workerId())
                .containsExactlyElementsOf(workersByPartition);

        var first = prepared.get(0);
        tracker.prepareTaskDispatch(first.request(), first.worker());
        try {
            assertThat(tracker.placementLoad(preferred)).isOne();
            assertThat(bound.prepare(window, 1, Instant.now())).singleElement()
                    .isInstanceOfSatisfying(DurableStageRuntime.PreparedTask.class,
                            task -> assertThat(task.worker()).isEqualTo(alternate));
        } finally {
            tracker.unregisterUndispatchedTask(key.executionId(), first.request().taskRequest().getAttempt().getTaskId());
        }
        assertThat(tracker.placementLoad(preferred)).isZero();
        assertThat(bound.prepare(window + 1, 1, Instant.now())).singleElement()
                .isInstanceOfSatisfying(DurableStageRuntime.PreparedTask.class,
                        task -> assertThat(task.worker()).isEqualTo(preferred));
    }

    private static GenerationSplit placementSplit(int partition, long bytes) {
        String object = "object-" + partition;
        var file = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET).build();
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.raw.items", "41", object, "s3://placement/" + object + ".parquet",
                0, bytes, java.util.Map.of(), file));
        return GenerationSplit.of(object, split.toByteArray());
    }

    private DurablePartitionRequest.ExchangeAccess placementExchange(GenerationJobKey key,
            GenerationDispatchSpec placementSpec, ExecutionAnchor owner, int partitions) {
        long epoch = 7;
        var checksum = ShuffleProducerSetChecksum.forContiguousPartitions(key.executionId(), 1, epoch, partitions);
        var registration = new ShuffleRegistration(key.executionId(), 1, 1, 0, false, epoch, partitions, checksum);
        var evidence = new DurableStageShuffleEvidence(ModelAuthorityFixtures.artifacts().exchanges(dataSource),
                placementSpec, "41", () -> GenerationExecutionOwner.from(owner));
        evidence.registered(registration, allocation(), shuffleOwner(owner));
        var route = new ShuffleServiceAddress("shuffle", 9443, "shuffle");
        var endpoint = new ShuffleServerEndpoint("shuffle", 9443, 0, 1, "shuffle");
        var grant = new ShuffleAccess(new byte[] {1}, System.currentTimeMillis() + 60_000L);
        var handle = new ShuffleHandle(allocation().shuffleId(), List.of(endpoint), route,
                grant, grant, grant, grant, partitions, checksum);
        var config = new ShuffleConfig("ARROW_BATCH", "none", 10_000, "MEMORY_ONLY", 1, List.of());
        return new DurablePartitionRequest.ExchangeAccess(epoch, List.of(), config, handle,
                (id, address, endpoints, count) -> allocation().descriptor());
    }

    private static byte[] placementProducerPlan() {
        var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE))));
        var source = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "items"))));
        var exchange = Rel.newBuilder().setExchange(ExchangeRel.newBuilder().setInput(source)
                .setPartitionCount(1).setRoundRobin(ExchangeRel.RoundRobin.newBuilder().setExact(true)));
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(exchange).addNames("id")));
        SubstraitProtocolVersion.stamp(plan);
        return plan.build().toByteArray();
    }

    @Test
    void idempotentRelationalAdmissionReadsOnlyFrozenSplitsAndKeepsExactOrdinals() throws Exception {
        var key = new GenerationJobKey(KEY.tenantId(), "admission-replay");
        int partitions = 8;
        var dispatch = specification(key, partitions);
        var pages = new java.util.ArrayList<GenerationPage>();
        for (int partition = 0; partition < partitions; partition++) {
            String pageId = "producer-" + (partitions - partition);
            pages.add(new GenerationPage(key.jobId(), pageId, 1, partition, partition,
                    GenerationPageKind.RELATIONAL_COMPUTE,
                    List.of(GenerationSplit.of("source-" + partition, new byte[]{(byte) partition, 1}),
                            GenerationSplit.of("source-" + partition + "-next", new byte[]{(byte) partition, 2})),
                    List.of(), 3));
        }
        var terminal = new GenerationPage(key.jobId(), "terminal-0", 0, 0, partitions,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3);
        pages.add(terminal);
        var job = job(key, pages.size());
        builds.createJob(job, dispatch, pages);
        installStatementCounters();

        String pageSql = "SELECT%FROM artifact_build_pages WHERE tenant_id=%ORDER BY page_ordinal%";
        String splitSql = "SELECT%FROM artifact_build_page_sources%";
        String dependencySql = "SELECT%FROM artifact_build_page_dependencies%";
        long pageBefore = statementReads(pageSql);
        long splitBefore = statementReads(splitSql);
        long dependencyBefore = statementReads(dependencySql);

        builds.createJob(job, dispatch, pages);

        assertThat(statementReads(pageSql) - pageBefore).isOne();
        assertThat(statementReads(splitSql) - splitBefore).isOne();
        assertThat(statementReads(dependencySql) - dependencyBefore).isZero();
        try (var connection = dataSource.getConnection()) {
            assertThat(new PostgresGenerationQueries().loadPages(connection, key.tenantId(), key.jobId()))
                    .containsExactlyElementsOf(pages);
        }

        var first = pages.get(0);
        pages.set(0, new GenerationPage(key.jobId(), first.pageId(), first.stageId(), first.partitionId(),
                first.pageOrdinal(), first.kind(), List.of(first.splits().get(1), first.splits().get(0)),
                List.of(), first.maxAttempts()));
        assertThatThrownBy(() -> builds.createJob(job, dispatch, pages))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("different work pages");
    }

    @Test
    void aBlockedOrFailedCohortDoesNotConsumeAnyNewAttempt() {
        var key = new GenerationJobKey(KEY.tenantId(), "atomic-page-claims");
        var owner = createWideJob(key, 4);
        var claims = partitionClaims(key, owner, 0, 4);
        stages.preparePartition(claims.get(3), prepared -> prepared.lease()).orElseThrow();

        assertThat(stages.preparePartitions(claims, prepared -> {
            throw new AssertionError("A partly available cohort must not prepare a request");
        })).isEmpty();
        var failure = new IllegalStateException("request preparation failed");
        assertThatThrownBy(() -> stages.preparePartitions(claims.subList(0, 3), prepared -> {
            if (prepared.lease().partitionId() == 2) throw failure;
            return prepared.lease();
        })).isSameAs(failure);

        assertThat(stages.preparePartitions(claims.subList(0, 3), prepared -> prepared.lease()))
                .hasSize(3).allSatisfy(claimedLease -> assertThat(claimedLease.attemptId()).isZero());
    }

    @Test
    void mixedWindowRestoresExactWinnerAndRollsBackEveryFreshLeaseOnPreparationFailure() {
        var key = new GenerationJobKey(KEY.tenantId(), "mixed-durable-window");
        var owner = createWideJob(key, 3);
        placementExchange(key, specification(key, 3), owner, 3);
        var original = stages.preparePartition(partitionClaims(key, owner, 0, 1).get(0),
                evidence -> evidence.lease()).orElseThrow();
        byte[] nativeReport = {1, 2, 3};
        assertThat(stages.completeProducer(new GenerationStageExecutionStore.ProducerCompletion(key,
                GenerationExecutionOwner.from(owner), 1, 0, 7, original.attemptId(), original.fencingToken(),
                original.ownerEpoch(), nativeReport, Instant.now()))).isTrue();

        var window = new GenerationStageExecutionStore.PartitionWindow(
                key, owner, 1, 0, 3, 8, Duration.ofMinutes(1), Instant.now());
        var failure = new IllegalStateException("second fresh request failed");
        assertThatThrownBy(() -> stages.prepareWindow(window, (partition, winner) -> partition, evidence -> {
            if (evidence.lease().partitionId() == 2) throw failure;
            return evidence.lease().partitionId();
        })).isSameAs(failure);

        var prepared = stages.prepareWindow(window, (partition, winner) -> {
            assertThat(winner.originalWireBytes()).isEqualTo(nativeReport);
            assertThat(winner.fencingToken()).isEqualTo(original.fencingToken());
            return partition;
        }, evidence -> {
            assertThat(evidence.lease().attemptId()).isZero();
            return evidence.lease().partitionId();
        });
        assertThat(prepared).containsExactly(0, 1, 2);
    }

    private ExecutionAnchor createWideJob(GenerationJobKey key, int partitions) {
        var wideSpec = specification(key, partitions);
        var pages = new java.util.ArrayList<GenerationPage>();
        for (int partition = 0; partition < partitions; partition++) {
            String pageId = "producer-" + partition;
            pages.add(new GenerationPage(key.jobId(), pageId, 1, partition, partition,
                    GenerationPageKind.RELATIONAL_COMPUTE, List.of(), List.of(), 3));
        }
        pages.add(new GenerationPage(key.jobId(), "terminal-0", 0, 0, partitions,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3));
        builds.createJob(job(key, pages.size()), wideSpec, pages);
        return executions.takeOwnership(key.tenantId(), key.jobId(), "report-coordinator", 8);
    }

    private static List<GenerationStageExecutionStore.PartitionClaim> partitionClaims(
            GenerationJobKey key, ExecutionAnchor owner, int first, int count) {
        Instant now = Instant.now();
        return java.util.stream.IntStream.range(first, first + count)
                .mapToObj(partition -> new GenerationStageExecutionStore.PartitionClaim(
                        key, owner, 1, partition, partition, 8, Duration.ofMinutes(1), now)).toList();
    }

    private void installStatementCounters() throws java.sql.SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public");
        }
    }

    private long executionRouteReads() throws java.sql.SQLException {
        return statementReads("SELECT tenant_id,job_id FROM artifact_execution_routes WHERE execution_id=%");
    }

    private ExchangeReads exchangeReads() throws java.sql.SQLException {
        return new ExchangeReads(
                statementReads("SELECT exchange_id,producer_stage_id,consumer_stage_id,%FROM artifact_stage_exchanges WHERE tenant_id=%"),
                statementReads("SELECT registration_bytes,registration_sha256 FROM artifact_exchange_registrations WHERE tenant_id=%"),
                statementReads("SELECT finalization_bytes,finalization_sha256 FROM artifact_exchange_finalizations WHERE tenant_id=%"),
                statementReads("SELECT source_snapshot FROM artifact_build_jobs WHERE tenant_id=%"),
                statementReads("WITH locked_edges AS MATERIALIZED%"));
    }

    private record ExchangeReads(long graph, long registration, long finalization, long snapshot, long combined) {
        ExchangeReads since(ExchangeReads before) {
            return new ExchangeReads(graph - before.graph, registration - before.registration,
                    finalization - before.finalization, snapshot - before.snapshot, combined - before.combined);
        }
    }

    private long statementReads(String pattern) throws java.sql.SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT COALESCE(SUM(calls), 0) FROM public.pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND query LIKE ?
                """)) {
            statement.setString(1, pattern);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    @Test
    void aRevokedGraphCancelsOnlyUnfinishedWorkAndKeepsOriginalEvidence() throws Exception {
        byte[] winner = originalWire(request);
        assertThat(receiver.onTaskStatus(status(request, winner))).isTrue();
        var original = stages.prepareExecution(KEY, anchor).exchanges().get(0).registration();
        var revoked = revokeSourceSelect();

        assertThat(stages.cancelRevokedExecution(KEY, anchor, Instant.now())).isTrue();
        assertThat(stages.cancelRevokedExecution(KEY, anchor, Instant.now())).isFalse();
        var job = builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow();
        assertThat(job.state()).isEqualTo(GenerationJobState.CANCELLED);
        assertThat(job.completedPages()).isOne();
        assertStoredReport(winner);
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT p.state, j.failure_reason FROM artifact_build_jobs j
                JOIN artifact_build_pages p USING (tenant_id, job_id)
                WHERE j.tenant_id=? AND j.job_id=? AND p.page_id='terminal-0'
                """)) {
            statement.setString(1, KEY.tenantId());
            statement.setString(2, KEY.jobId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("CANCELLED");
                assertThat(rows.getString(2)).isNotBlank();
            }
        }
        new JdbcGrantStore(dataSource).addGrant(revoked);
        var exchanges = ModelAuthorityFixtures.artifacts().exchanges(dataSource);
        assertThat(exchanges.load(KEY, GenerationExecutionOwner.from(anchor)).get(0).registration())
                .isEqualTo(original);
    }

    @Test
    void aRegrantBeforeSettlementPreservesTheCurrentIssuedAttempt() throws Exception {
        var revoked = revokeSourceSelect();
        new JdbcGrantStore(dataSource).addGrant(revoked);
        assertThat(stages.cancelRevokedExecution(KEY, anchor, Instant.now())).isFalse();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.RUNNING);
        assertThat(receiver.onTaskStatus(status(request, originalWire(request)))).isTrue();
        assertThat(committedAtStageFinish).isTrue();
    }

    @Test
    void aLateDenialCannotCancelAfterAnExactOwnerTransfer() {
        revokeSourceSelect();
        var replacement = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "replacement-coordinator", 9);
        assertThatThrownBy(() -> stages.cancelRevokedExecution(KEY, anchor, Instant.now()))
                .isInstanceOf(GenerationExecutionOwnerLostException.class);
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.RUNNING);
        assertThat(stages.cancelRevokedExecution(KEY, replacement, Instant.now())).isTrue();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.CANCELLED);
    }

    private PrivilegeGrant revokeSourceSelect() {
        var grants = new JdbcGrantStore(dataSource);
        var grant = grants.listGrantsForRoles(Set.of("artifact_builder")).stream()
                .filter(permission -> permission.privilege() == Privilege.SELECT
                        && permission.coversTable("lake", "raw", "items")).findFirst().orElseThrow();
        assertThat(grants.revokeGrant(grant.id())).isTrue();
        assertThatThrownBy(() -> stages.prepareExecution(KEY, anchor))
                .isInstanceOf(AuthorizationDeniedException.class);
        return grant;
    }

    @Test
    void aFormerOwnerCannotAdvanceTheOrdinaryDagOrThePersistedPage() throws Exception {
        executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "replacement-coordinator", 9);
        assertThat(receiver.onTaskStatus(status(request, originalWire(request)))).isFalse();
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.RUNNING);
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isZero();
        assertThat(committedAtStageFinish).isFalse();
    }

    @Test
    void pendingCompletionCannotCommitAndIsRetryableAfterRealScheduling() throws Exception {
        tracker.unregisterUndispatchedTask(KEY.executionId(), TASK);
        tracker.registerTask(KEY.executionId(), TASK);
        tracker.registerTaskRequest(TASK, request);
        tracker.registerTaskAttempt(TASK, TaskAttemptDescriptor.from(request.taskRequest().getAttempt()));
        var finished = status(request, originalWire(request));
        assertThat(receiver.onTaskStatus(finished)).isFalse();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isZero();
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
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isEqualTo(1);
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.FINISHED);
    }

    @Test
    void preparedIdentityWithoutRegisteredTaskCannotCommitAProducerWinner() throws Exception {
        tracker.unregisterUndispatchedTask(KEY.executionId(), TASK);
        tracker.registerTaskRequest(TASK, request);
        tracker.registerTaskAttempt(TASK, TaskAttemptDescriptor.from(request.taskRequest().getAttempt()));
        assertThat(receiver.onTaskStatus(status(request, originalWire(request)))).isFalse();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isZero();
        assertThat(producer.stateMachine().getState()).isEqualTo(StageState.RUNNING);
        assertThat(committedAtStageFinish).isFalse();
    }

    @Test
    void restartLoadsTheOriginalWinnerWithoutRewritingItToTheNewAuthority() throws Exception {
        byte[] original = originalWire(request);
        assertThat(receiver.onTaskStatus(status(request, original))).isTrue();
        var replacement = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "replacement-coordinator", 9);
        var runtime = runtime(replacement);
        var restored = restoreProducer(runtime);
        assertThat(restored).isEqualTo(TaskReport.parseFrom(original));
        assertStoredReport(original);
        assertThat(restored.getAttempt()).isEqualTo(request.taskRequest().getAttempt());
        assertThat(restored.getAttempt().getExecutionOwner().getOwnerId()).isEqualTo(anchor.ownerId());
        assertThat(runtime.control().authority().executionAnchor().ownerId()).isEqualTo(replacement.ownerId());
        assertThat(runtime.control().planEpoch(1)).isEqualTo(7);
        assertThat(queries.getQueryState(KEY.executionId())).isEmpty();
    }

    @Test
    void storedWinnerWithValidDigestCannotChangeTheOriginalAllocationEpoch() throws Exception {
        var attempt = request.taskRequest().getAttempt();
        byte[] changed = originalWire(request(8));
        assertThat(stages.completeProducer(new GenerationStageExecutionStore.ProducerCompletion(KEY,
                GenerationExecutionOwner.from(anchor), attempt.getStageId(), attempt.getPartitionId(),
                attempt.getPlanEpoch(), attempt.getAttemptId(), attempt.getFencingToken(), attempt.getControlEpoch(),
                changed, Instant.now()))).isTrue();

        var replacement = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "replacement-coordinator", 9);
        var runtime = runtime(replacement);
        assertThatThrownBy(() -> restoreProducer(runtime))
                .hasMessageContaining("original allocation epoch");
    }

    @Test
    void finalizedExchangeDoesNotReloadProducerReportsForClaimOrReplay() throws Exception {
        assertThat(receiver.onTaskStatus(status(request, originalWire(request)))).isTrue();
        var store = ModelAuthorityFixtures.artifacts().exchanges(dataSource);
        var owner = GenerationExecutionOwner.from(anchor);
        var registration = store.load(KEY, owner).get(0).registration();
        byte[] provider = new byte[]{1, 4, 2};
        var proof = new GenerationExchangeFinalization(registration.exchangeId(),
                GenerationExchangeEvidenceCodec.sha256(registration), registration.shuffleId(),
                registration.planEpoch(), owner, registration.producerCount(), registration.producerSetSha256(),
                List.of(new GenerationExchangeFinalization.Partition(0, 0, 0, -1, "d".repeat(64))),
                0, 0, Sha256Digests.sha256Hex(provider));

        installStatementCounters();
        String reportScan = "SELECT partition_id,state,report_bytes,report_sha256,%FROM artifact_build_pages%";
        String exactRegistration = "WITH exact_registration_edge AS MATERIALIZED%";
        long before = statementReads(reportScan);
        long registrationsBefore = statementReads(exactRegistration);
        String graphLookup = "SELECT exchange_id,producer_stage_id,consumer_stage_id,%"
                + "FROM artifact_stage_exchanges WHERE tenant_id=%";
        long globalBefore = statementReads(graphLookup);
        store.finalizeExchange(KEY, owner, proof, provider);
        store.finalizeExchange(KEY, owner, proof, provider);
        assertThat(statementReads(exactRegistration) - registrationsBefore).isEqualTo(2);
        assertThat(statementReads(graphLookup) - globalBefore).isZero();
        assertThat(stages.prepareExecution(KEY, anchor).exchanges()).singleElement()
                .satisfies(evidence -> assertThat(evidence.finalization()).contains(proof));
        String splitLookup = "SELECT%source_object_id,split_bytes,split_sha256%FROM artifact_build_page_sources%";
        String dependencyLookup = "SELECT%dependency_page_id%FROM artifact_build_page_dependencies%";
        long splitsBefore = statementReads(splitLookup);
        long dependenciesBefore = statementReads(dependencyLookup);
        var terminal = stages.preparePartition(claim(0, 1), prepared -> prepared.lease()).orElseThrow();
        assertThat(terminal.splits()).isEmpty();
        assertThat(terminal.dependencyPageIds()).isEmpty();
        var leasedEvidence = stages.prepareLeasedPartition(terminal, Instant.now(), prepared -> prepared.exchanges());
        assertThat(statementReads(splitLookup) - splitsBefore).isZero();
        assertThat(statementReads(dependencyLookup) - dependenciesBefore).isZero();
        assertThat(leasedEvidence).singleElement()
                .satisfies(evidence -> assertThat(evidence.finalization()).contains(proof));
        assertThat(statementReads(reportScan) - before).isZero();
    }

    private TaskReport restoreProducer(DurableStageRuntime runtime) {
        var plan = new DurablePartitionRequest.StageRequestPlan(spec.stageGraph().requireStage(1), List.of());
        var windows = runtime.bindStageWindows(1, plan, partition -> {
            throw new AssertionError("A restored partition must never build a new Worker request");
        });
        var restored = windows.prepare(0, 1, Instant.now());
        assertThat(restored).hasSize(1);
        return ((DurableStageRuntime.RestoredTask) restored.get(0)).report();
    }

    private DurableStageRuntime runtime(ExecutionAnchor current) {
        return runtime(KEY, current, new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()));
    }

    private DurableStageRuntime runtime(GenerationJobKey key, ExecutionAnchor current, WorkerManager workers) {
        return new DurableStageRuntime(stages.prepareExecution(key, current), new DurableStageRuntime.Dependencies(
                stages, workers,
                new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()), () -> 9, Duration.ofMinutes(2),
                (task, issued) -> { throw new AssertionError("Winner replay must not issue a Worker"); },
                (task, acknowledgement) -> { throw new AssertionError("Winner replay must not dispatch a Worker"); },
                ModelAuthorityFixtures.artifacts().exchanges(dataSource),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory(), tracker::placementLoad,
                new org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation(
                        ignored -> {}, java.time.Clock.systemUTC(), (job, candidates) -> {
                            throw new AssertionError("This fixture has no retained receipt candidates");
                        })));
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
        builder.getAttemptBuilder().setPlanEpoch(epoch).setAttemptId(lease.attemptId())
                .setFencingToken(lease.fencingToken()).setControlEpoch(lease.ownerEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()));
        builder.getSecurityBuilder().setTenantId(KEY.tenantId()).setPrincipal(spec.principal());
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

    private GenerationStageExecutionStore.PartitionClaim claim(int stage, int ordinal) {
        return new GenerationStageExecutionStore.PartitionClaim(KEY, anchor, stage, 0, ordinal,
                8, Duration.ofMinutes(1), Instant.now());
    }

    private Stage producerStage() {
        var serialized = new AuthorizedStageGraph.SerializedStage(1, 1, "COMPUTE",
                new SerializedPlanFragment(new byte[]{1}, List.of(), List.of()), List.of(), List.of("id"), List.of(), List.of(), -1, -1);
        var stage = Stage.create(new StageNode(1, serialized, 1, "COMPUTE", List.of()), KEY.executionId());
        stage.stateMachine().tryTransitionTo(StageState.SCHEDULING);
        stage.stateMachine().tryTransitionTo(StageState.RUNNING);
        return stage;
    }

    private void registerExchange() {
        journal(anchor).registered(shuffleRequest(7), allocation(), shuffleOwner(anchor));
    }

    @Test
    void shuffleJournalRequiresExactStageAndCurrentAuthorityBeforeRecovery() throws Exception {
        var original = journal(anchor);
        var registered = shuffleRequest(7);
        var replacement = executions.takeOwnership(KEY.tenantId(), KEY.jobId(), "replacement", 9);
        installStatementCounters();
        var readsBefore = exchangeReads();
        String separateIdentity = "SELECT j.source_snapshot, e.physical_producer_count%";
        long separateIdentityBefore = statementReads(separateIdentity);
        String exactRegistration = "WITH exact_registration_edge AS MATERIALIZED%";
        long exactRegistrationBefore = statementReads(exactRegistration);
        assertThatThrownBy(() -> original.restoredAllocation(registered))
                .isInstanceOf(GenerationExecutionOwnerLostException.class);
        var recovered = journal(replacement);
        assertThat(recovered.restoredAllocation(registered)).contains(allocation());
        assertThatThrownBy(() -> recovered.restoredAllocation(shuffleRequest(8)))
                .hasMessageContaining("requested stage cohort");
        assertThatThrownBy(() -> recovered.registered(registered, allocation(), shuffleOwner(anchor)))
                .hasMessageContaining("stale owner");
        recovered.registered(registered, allocation(), shuffleOwner(replacement));
        var reads = exchangeReads().since(readsBefore);
        assertThat(reads.combined()).isZero();
        assertThat(reads.registration()).isZero();
        assertThat(reads.graph()).isOne();
        assertThat(statementReads(separateIdentity) - separateIdentityBefore).isZero();
        assertThat(statementReads(exactRegistration) - exactRegistrationBefore).isEqualTo(3);
        assertThat(ModelAuthorityFixtures.artifacts().exchanges(dataSource)
                .load(KEY, GenerationExecutionOwner.from(replacement))).singleElement().satisfies(evidence ->
                        assertThat(evidence.registration().registeredOwner()).isEqualTo(GenerationExecutionOwner.from(anchor)));
    }

    private DurableStageShuffleEvidence journal(ExecutionAnchor owner) {
        return new DurableStageShuffleEvidence(ModelAuthorityFixtures.artifacts().exchanges(dataSource), spec, "41",
                () -> GenerationExecutionOwner.from(owner));
    }

    private static ShuffleRegistration shuffleRequest(long epoch) {
        return new ShuffleRegistration(KEY.executionId(), 1, 1, 0, false, epoch, 1,
                ShuffleProducerSetChecksum.forContiguousPartitions(KEY.executionId(), 1, epoch, 1));
    }

    private static ShuffleExecutionOwner shuffleOwner(ExecutionAnchor owner) {
        return new ShuffleExecutionOwner(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken());
    }

    private static Allocation allocation() {
        return new Allocation("allocation-1", ShuffleProviderDescriptor.of("test", 1, new byte[]{1, 2, 3}));
    }

    private static GenerationDispatchSpec specification() {
        return specification(KEY, 1, placementProducerPlan());
    }

    private static GenerationDispatchSpec specification(GenerationJobKey key, int parallelism) {
        return specification(key, parallelism, new byte[] {1});
    }

    private static GenerationDispatchSpec specification(GenerationJobKey key, int parallelism, byte[] producerPlan) {
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(GenerationStageGraph.StagePlan.of(1, parallelism, GenerationPageKind.RELATIONAL_COMPUTE,
                                producerPlan, GenerationStageTemplate.of(new byte[0], List.of(), List.of()),
                                List.of("lake.raw.items"), List.of("id"), false),
                        GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                                new byte[]{2}, GenerationStageTemplate.of(new byte[]{3}, List.of(), List.of()),
                                List.of(), List.of("id"), true)),
                List.of(new GenerationStageGraph.Exchange("exchange-1-0", 1, 0,
                        GenerationExchangeDistribution.SINGLETON, List.of(), 1, "BATCH_SERDE_ARROW_BATCH", true)), List.of());
        return GenerationDispatchSpecFactory.create(key.jobId(), graph, key.tenantId(), "report-principal",
                DeferredAuthorizationScope.raw(new QualifiedTableName("lake", "raw", "items"), Set.of("id"),
                        new QualifiedTableName("lake", "features", "output")),
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
    }

    private static GenerationJob job() {
        return job(KEY, 2);
    }

    private static GenerationJob job(GenerationJobKey key, int expectedPages) {
        var now = Instant.now();
        return new GenerationJob(key.tenantId(), key.jobId(), "feature-view/output", GenerationOutputTypeIds.TABULAR_EXPORT,
                key.jobId(), "lake.raw.items", "41", GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshot("lake.raw.items", "41"), GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS,
                "s3://warehouse/" + key.jobId(), "pangrova.tabular-export.arrow-stream", 1, 0, "a".repeat(64),
                "native", "", key.jobId(), expectedPages, 0, GenerationJobState.QUEUED, 0, now, now, now);
    }

    private static QueryManager queryManager(WorkerManager workers, CoordinatorTaskTracker tracker) {
        var scheduler = new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty());
        var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider());
        var dispatcher = new QueryDispatcher(QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null,
                remote, scheduler, workers, tracker, null, null, null, 0L), null, null);
        return new QueryManager(QueryManagerTestContexts.minimal(dispatcher, new NoOpTracingProvider()));
    }
}
