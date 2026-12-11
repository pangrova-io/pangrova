package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.JsonUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.iceberg.IcebergCompactionWorkerResources;
import org.pangrova.connector.iceberg.IcebergReservedFileIO;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionFinalizationArtifact;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionCatalogs;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.connector.iceberg.write.IcebergCompactionResult;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.execution.CompositeTaskExecutor;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.TenantExecutionQuotaEnforcer;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;

import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.LongSupplier;
import org.pangrova.coordinator.query.statement.WorkerCompactionPlanningLease;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual same-host Worker and original PostgreSQL source, with no deployed remote Iceberg qualification. */
final class IcebergRetainedCompactionWorkerFixture {
    static final String WORKER = "iceberg-retained-local-worker";
    private static final long MIB = 1024 * 1024;
    private static final long NODE_BYTES = 64 * MIB;
    private static final NativeSortBudget NATIVE = new NativeSortBudget(4 * MIB, 32 * MIB, 4 * MIB, 64 * MIB, 1);

    private IcebergRetainedCompactionWorkerFixture() {}

    record FinalRun(JdbcManagedSourceCatalog host, IcebergCompactionAdmission.PublicationInput original,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request candidate,
            IcebergCompactionTerminalEvidence terminal) {
        IcebergCompactionTerminalEvidence replay() throws java.io.IOException {
            return host.publishIcebergCompaction(original, settlements, candidate);
        }
    }

    record FinalizationCall(IcebergCompactionFinalizationArtifact artifact, WorkerCompactionPlanningLease planner,
            IcebergCompactionCatalogs catalogs, List<Long> expectedDeleteRows) {
        FinalizationCall(IcebergCompactionFinalizationArtifact artifact, WorkerCompactionPlanningLease planner,
                IcebergCompactionCatalogs catalogs) {
            this(artifact, planner, catalogs, List.of());
        }
        FinalizationCall {
            expectedDeleteRows = List.copyOf(expectedDeleteRows);
        }
    }

    /** Provider-neutral test custody; the existing real S3 and OSS SDK fixtures keep their own TLS and object stores. */
    record WireSession(Supplier<ObjectStoreAccessorProvider> stores, LongSupplier puts) {
        static WireSession s3(S3SdkWireFixture.Session wire) {
            return new WireSession(wire::provider,
                    () -> wire.wire().requests().stream().filter(r -> "PUT".equals(r.method())).count());
        }

        static WireSession oss(OssSdkWireFixture.Session wire) {
            return new WireSession(wire::provider,
                    () -> wire.wire().requests().stream().filter(r -> "PUT".equals(r.method())).count());
        }

        ObjectStoreAccessorProvider provider() { return stores.get(); }
        long putCount() { return puts.getAsLong(); }
    }

    static Optional<FinalRun> verify(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, S3SdkWireFixture.Session wire,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, CompactionPlanPage page,
            Map<String, String> resolved, Optional<ActualNativeTaskFixture> nativeRuntime,
            Optional<FinalizationCall> finalArtifact)
            throws Exception {
        return verify(db, first, retained, WireSession.s3(wire), context, page, resolved, nativeRuntime, finalArtifact,
                Optional.empty());
    }

    static Optional<FinalRun> verify(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, WireSession wire,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, CompactionPlanPage page,
            Map<String, String> resolved, Optional<ActualNativeTaskFixture> nativeRuntime,
            Optional<FinalizationCall> finalArtifact, Optional<ProcessIncarnationStore> prequalified)
            throws Exception {
        if (finalArtifact.isPresent()) {
            try (var remote = IcebergOriginalStageTransportFixture.start(db, context, finalArtifact.orElseThrow())) {
                return verifyOnWorker(db, first, retained, wire, context, page, resolved, nativeRuntime, finalArtifact,
                        Optional.of(remote), prequalified);
            }
        }
        return verifyOnWorker(db, first, retained, wire, context, page, resolved, nativeRuntime, finalArtifact,
                Optional.empty(), prequalified);
    }

    private static Optional<FinalRun> verifyOnWorker(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, WireSession wire,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, CompactionPlanPage page,
            Map<String, String> resolved, Optional<ActualNativeTaskFixture> nativeRuntime,
            Optional<FinalizationCall> finalArtifact, Optional<IcebergOriginalStageTransportFixture> remote,
            Optional<ProcessIncarnationStore> prequalified) throws Exception {
        Optional<FinalRun> published = Optional.empty();
        var original = context.source().request();
        var pages = new JdbcCompactionPageAuthority(db);
        var issued = pages.issue(page).issued();
        var attempt = issued.attempts().get(0);
        var work = new CompactionStageCodec.Work(original.catalog(), original.key().table().schema(),
                original.key().table().table(), page.cursor().ordinal(), attempt);
        Path directory = Files.createTempDirectory("iceberg-retained-ordinary-worker-");
        Path drafts = Files.createDirectory(directory.resolve("drafts"));
        boolean sorted = nativeRuntime.isPresent();
        boolean deleteAware = IcebergCompactionAdmission.isDeleteAwareReference(attempt.group());
        if (deleteAware && prequalified.isEmpty()) throw new IllegalStateException("Expected exact V3 Worker peer");
        var sortBudget = nativeRuntime.map(ignored -> NATIVE);
        var sdk = remote.map(transport -> transport.resources(context.source().declaration(), original.tenant(),
                resolved, drafts, 1024 * MIB, 4L * 1024 * MIB, sortBudget, deleteAware)).orElseGet(() -> new IcebergCompactionWorkerResources(
                        context.source().declaration(), original.tenant(), resolved,
                        context.host()::openIcebergCompactionStage,
                        drafts, new IcebergReservedFileIO.Limits(2 * MIB, 4 * MIB, 4096, 4), sortBudget, deleteAware));
        var node = nativeRuntime.map(ActualNativeTaskFixture::nodePool)
                .orElseGet(() -> new RootMemoryPool(WORKER, NODE_BYTES).createNodePool(WORKER, NODE_BYTES));
        var tenants = new TenantResourceTracker();
        var arbitrator = nativeRuntime.map(ActualNativeTaskFixture::arbitrator)
                .orElseGet(() -> new MemoryArbitrator(NODE_BYTES, 0, tenants));
        long beforeNode = node.getUsedBytes();
        long beforeShared = arbitrator.getUsedMemory();
        var resources = new ResourceManager(arbitrator, new ThreadBudgetTracker(8, 4, 2), new SpillManager());
        var incarnation = sorted ? nativeRuntime.orElseThrow().admissionIncarnation()
                : prequalified.orElseGet(() -> ProcessIncarnationStore.open(directory.resolve("worker-admission")));
        Path spill = Files.createDirectory(directory.resolve("native-spill"));
        var backend = sorted ? new WorkerCompactionTaskBackend(List.of(sdk), 1, 1, () -> {},
                () -> arbitrator, () -> node, spill::toString) : new WorkerCompactionTaskBackend(sdk, 1, 1);
        var executor = new CompositeTaskExecutor(nativeRuntime.map(ActualNativeTaskFixture::executor)
                .orElseGet(NativeTaskExecutor::new), List.of(backend));
        var transports = nativeRuntime.map(ActualNativeTaskFixture::transports)
                .orElseGet(() -> new TransportRefs(null, null, TestExchangeTransport.INSTANCE));
        var reports = new CopyOnWriteArrayList<TaskStatusReport>();
        var manager = new TaskManager(new TaskManagerContext(reports::add, executor,
                new MemoryRefs(resources, node, null), transports,
                Executors.newSingleThreadExecutor()), WORKER, 0.0, incarnation, TaskLifecycleMetrics.disabled());
        if (!sorted) manager.setQuotaEnforcer(new TenantExecutionQuotaEnforcer(tenants));
        manager.requireControlEpochHandshake();
        manager.observeControlEpoch(1);
        String secret = UUID.randomUUID().toString();
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(0, "127.0.0.1", 0,
                secret).withBindHost("127.0.0.1"), manager, transports.exchangeTransport());
        try (AutoCloseable workerOwner = sorted ? manager::close : () -> incarnation.closeAfterDrain(manager::close)) {
            server.start();
            try (AutoCloseable serverOwner = server::stop) {
                var identity = manager.workerExecutionIdentity().toProto();
                register(db, identity, server.getPort());
                remote.ifPresent(transport -> transport.register(WORKER, identity, sortBudget, deleteAware));
                var task = request(original, work, context, identity, sortBudget);
                if (deleteAware) {
                    var actualWorker = new org.pangrova.coordinator.worker.WorkerInfo(WORKER, "127.0.0.1",
                            server.getPort(), 8082, 0, org.pangrova.scheduler.api.enums.HealthState.ACTIVE,
                            org.pangrova.common.enums.MemoryPressure.NONE, 0, 0, NODE_BYTES, java.time.Instant.now(),
                            1, null, 2, null, List.of(), null,
                            org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory(),
                            manager.workerExecutionIdentity());
                    var originalGrant = task.getResourceGrant();
                    var qualified = finalArtifact.orElseThrow().catalogs().grants(
                            (worker, security, candidate) -> Optional.of(originalGrant));
                    assertThat(qualified.grant(actualWorker, original.security(), work)).contains(originalGrant);
                }
                assertThat(manager.qualifiesCompactionStage(task)).isTrue();
                assertThat(send(client, server.getPort(), secret, "POST", "/compaction-preflight", task.toByteArray())
                        .statusCode()).isEqualTo(204);
                var event = enroll(db, task, context, server.getPort());
                var exact = CompactionStageRequest.admitted(task);
                assertThat(context.host().openIcebergCompactionStage(exact).original())
                        .isEqualTo(context.source().original());
                assertThat(physicalReceipts(db, retained, context, exact)).isEmpty();
                // The Worker returns an internal handle; report/authority identity remains the original canonical attempt.
                assertThat(send(client, server.getPort(), secret, "POST", "", SubmitTaskRequest.from(task).encode())
                        .statusCode()).isEqualTo(200);
                String taskId = task.getAttempt().getTaskId();
                await().atMost(Duration.ofSeconds(60)).until(() -> reports.stream().anyMatch(report ->
                        taskId.equals(report.taskId()) && report.terminalEvidence() != null));
                var terminal = reports.stream().filter(report -> taskId.equals(report.taskId())
                        && report.terminalEvidence() != null).findFirst().orElseThrow();
                assertThat(terminal.workerId()).isEqualTo(WORKER);
                var report = terminal.terminalEvidence().report();
                var receipt = CompactionStageCodec.requireStageReport(task, report);
                var expectedRows = finalArtifact.map(FinalizationCall::expectedDeleteRows).orElse(List.of());
                assertThat(receipt.outputFiles()).isEqualTo(deleteAware && expectedRows.isEmpty() ? 1 : 2);
                assertThat(report.getExecutionDrainState()).isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
                var exactOutputs = physicalReceipts(db, retained, context, exact);
                var compact = joinedDrain(client, server.getPort(), secret, task);
                persistTerminalAndDrain(db, task, work, event, terminal, report, receipt, compact);
                assertThat(pages.settleAfterDrains(issued, List.of(receipt)).settled()).contains(List.of(receipt));
                var reopened = physicalReceipts(db, retained, context, exact);
                assertThat(reopened).isEqualTo(exactOutputs);
                var finalInput = new IcebergCompactionAdmission.PublicationInput(context.source().original(),
                        original, attempt.plan());
                CompactionMaintenance.SettlementSource settledPages = visitor -> {
                    var stored = pages.load(page.cursor()).orElseThrow();
                    visitor.accept(new CompactionMaintenance.Settlement(stored.issued().page(),
                            stored.settled().orElseThrow()));
                };
                var finalSource = context.host().openIcebergCompactionSettlements(finalInput, settledPages);
                finalSource.requireActive().run();
                var settled = finalSource.groups().require(page.cursor().ordinal(), receipt);
                assertThat(settled.receipt()).isEqualTo(receipt);
                assertThat(finalSource.settlementSha256()).hasSize(64);
                assertThat(context.host().openIcebergCompactionSettlements(finalInput, settledPages)
                        .settlementSha256()).isEqualTo(finalSource.settlementSha256());
                verifyPhysical(first, retained, wire, context, attempt, settled, reopened, directory,
                        sorted, deleteAware, expectedRows);
                if (finalArtifact.isPresent()) {
                    published = Optional.of(publish(db, retained, wire, context.host(), finalInput, settledPages,
                            finalArtifact.orElseThrow(), deleteAware));
                }
                try (var files = Files.list(drafts)) {
                    assertThat(files).isEmpty();
                }
            }
        }
        assertThat(node.getUsedBytes()).isEqualTo(beforeNode);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(beforeShared);
        assertThat(tenants.getMemoryUsage(original.tenant())).isZero();
        return published;
    }

    private static FinalRun publish(DataSource db, IcebergCatalogPublication.Retained retained,
            WireSession wire, JdbcManagedSourceCatalog host,
            IcebergCompactionAdmission.PublicationInput input, CompactionMaintenance.SettlementSource settlements,
            FinalizationCall finalization, boolean deleteAware) throws Exception {
        var artifact = finalization.artifact();
        var source = host.openIcebergCompactionFinalMetadata(input, settlements);
        var interrupted = new InterruptedFinalConfirmation(source.metadata());
        var interruptedSource = new IcebergCompactionAdmission.FinalMetadataSource(source.settled(),
                source.parent(), source.admitted(), interrupted);
        assertThatThrownBy(() -> artifact.prepare(interruptedSource, settlements))
                .isInstanceOf(IOException.class).hasMessage("Ordinary final metadata confirmation interrupted");
        assertThat(pointer(db)).isEqualTo(retained.metadataUri());
        var original = interrupted.slot.get();
        assertThat(original).isNotNull();
        var exactAck = source.metadata().acknowledged(original);
        var before = host.openIcebergCompactionFinalMetadata(input, settlements);
        assertThat(before.admitted()).doesNotContainKey(original.uri());
        assertThat(originalState(before.metadata(), original)).isEqualTo(CatalogWriteObjectState.ACKNOWLEDGED);
        long puts = wire.putCount();
        // Restart the actual original finalizer with its real host authority, not the interruption fixture.
        var prepared = artifact.prepare(before, settlements);
        assertThat(prepared.request().metadataUri()).isEqualTo(original.uri());
        assertThat(originalState(before.metadata(), original)).isEqualTo(CatalogWriteObjectState.VERIFIED);
        assertThat(before.metadata().acknowledged(original)).isEqualTo(exactAck);
        assertThat(source.settled().settlementSha256()).isEqualTo(prepared.settlementSha256());
        assertThat(pointer(db)).isEqualTo(retained.metadataUri());
        assertThat(wire.putCount()).isEqualTo(puts);
        var resumed = host.openIcebergCompactionFinalMetadata(input, settlements);
        assertThat(artifact.prepare(resumed, settlements)).isEqualTo(prepared);
        assertThat(wire.putCount()).isEqualTo(puts);
        // The actual existing CompactionMaintenance.publish bridge runs the original host-owned finalization.
        assertThat(finalization.planner().settlesDurableNoRewrite()).isTrue();
        var publication = finalization.planner().publish(input.plan(), settlements, source.settled().requireActive());
        int dataFiles = deleteAware && finalization.expectedDeleteRows().isEmpty() ? 0 : 1;
        assertThat(publication).isEqualTo(new CompactionMaintenance.Publication(2, dataFiles, false));
        var terminal = prepared.terminal();
        assertThat(pointer(db)).isEqualTo(prepared.request().metadataUri());
        var result = new FinalRun(host, input, settlements, prepared.request(), terminal);
        assertThat(result.replay()).isEqualTo(terminal);
        assertThat(wire.putCount()).isEqualTo(puts);
        return result;
    }

    private static CatalogWriteObjectState originalState(CatalogWriteObjectReservation.Authority authority,
            CatalogWriteObjectReservation slot) throws IOException {
        UUID after = null;
        while (true) {
            var page = authority.recoverPage(after, 32);
            if (page.isEmpty()) throw new IllegalStateException("Original exact metadata slot is absent");
            for (var record : page) {
                if (record.slot().equals(slot)) return record.state();
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    /** Ordinary process interruption after a real provider PUT and independently persisted original ACK. */
    private static final class InterruptedFinalConfirmation implements CatalogWriteObjectReservation.Authority {
        private final CatalogWriteObjectReservation.Authority original;
        private final AtomicReference<CatalogWriteObjectReservation> slot = new AtomicReference<>();

        InterruptedFinalConfirmation(CatalogWriteObjectReservation.Authority original) { this.original = original; }
        @Override public CatalogWriteObjectReservation.Plan plan() { return original.plan(); }
        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum)
                throws IOException { return original.recoverPage(after, maximum); }
        @Override public CatalogWriteObjectReservation reserve(String uri, long bytes, String digest)
                throws IOException { return original.reserve(uri, bytes, digest); }
        @Override public void start(CatalogWriteObjectReservation value) throws IOException { original.start(value); }
        @Override public void acknowledge(CatalogWriteObjectReservation value, ExactObjectRevision revision)
                throws IOException { original.acknowledge(value, revision); }
        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation value)
                throws IOException { return original.acknowledged(value); }
        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation value,
                ExactObjectRevision revision, String digest) throws IOException {
            if (value.uri().contains(plan().fingerprint()) && slot.compareAndSet(null, value)) {
                // The official upload has finished and the original real journal contains its exact ACK.
                assertThat(original.acknowledged(value)).isEqualTo(revision);
                throw new IOException("Ordinary final metadata confirmation interrupted");
            }
            return original.confirm(value, revision, digest);
        }
    }

    private static String pointer(DataSource db) throws java.sql.SQLException {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT metadata_location FROM iceberg_tables WHERE catalog_name='lake'
                    AND table_namespace='db' AND table_name='docs' AND iceberg_type='TABLE'
                """); var row = q.executeQuery()) {
            if (!row.next()) throw new IllegalStateException("Original Iceberg SDK catalog pointer is absent");
            return row.getString(1);
        }
    }

    private static TaskRequest request(CompactionPlanningRequest original, CompactionStageCodec.Work work,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, WorkerExecutionIdentity worker,
            Optional<NativeSortBudget> sortBudget) {
        var anchor = context.anchor();
        var budget = original.budget();
        var grant = StageResourceGrant.newBuilder().setGrantId("ordinary-retained-stage")
                .setCpuSlots(1).setJvmHeapBytes(budget.maxWorkingSetBytesPerGroup())
                .setSpillBytes(budget.maxOutputBytesPerGroup())
                .setObjectStoreReadBytes(Math.addExact(budget.maxInputBytesPerGroup(),
                        budget.maxOutputBytesPerGroup()))
                .setObjectStoreWriteBytes(budget.maxOutputBytesPerGroup());
        sortBudget.ifPresent(nativeSort -> grant.setCompactionNativeSort(nativeSort.toWire())
                .setNativeMemoryBytes(Math.addExact(nativeSort.hostArrowBytes(), nativeSort.veloxMemoryBytes()))
                .setSpillBytes(Math.addExact(nativeSort.sdkSpoolBytes(), nativeSort.veloxSpillBytes())));
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId())
                        .setTaskId(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                        .setPlanEpoch(1).setFencingToken(anchor.fencingToken()).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()))
                        .setWorkerExecutionIdentity(worker))
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE).setSecurity(original.security())
                .setResourceGrant(grant)
                .setDeadlineEpochMs(original.deadlineEpochMs()).setCompactionStage(CompactionStageCodec.encode(work))
                .build();
    }

    private static void register(DataSource db, WorkerExecutionIdentity identity, int port) throws Exception {
        try (var conn = db.getConnection(); var insert = conn.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,registered_at_ms,
                    admission_domain_id,incarnation_id,capability_inventory_proto) VALUES (?,?,?,8082,?,?,?,?,?)
                """)) {
            insert.setString(1, WORKER);
            insert.setString(2, "127.0.0.1");
            insert.setInt(3, port);
            insert.setLong(4, System.currentTimeMillis());
            insert.setLong(5, System.currentTimeMillis());
            insert.setString(6, identity.getAdmissionDomainId());
            insert.setString(7, identity.getIncarnationId());
            // Actual local Worker identity, not a deployed Native capability inventory or credential.
            insert.setString(8, "fixture-unqualified-no-native-inventory");
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static TaskStateEvent enroll(DataSource db, TaskRequest task,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, int port) {
        var anchor = context.anchor();
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var event = new TaskStateEvent(new JournalEventContext(CompactionStageCodec.decodeTask(task).attempt()
                .attemptId(), System.currentTimeMillis(), anchor.ownerId()), anchor.executionId(),
                task.getAttempt().getTaskId(), WORKER, "SCHEDULED", 0, 0,
                new TaskIssuance("127.0.0.1", port, anchor.ownerIncarnation(), anchor.fencingToken(),
                        seal.toByteArray(), null, null,
                        new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false)));
        assertThat(new JdbcCompactionWorkerAuthority(db).enroll(event, task.toByteArray())).isTrue();
        return event;
    }

    private static HttpResponse<byte[]> send(HttpClient client, int port, String secret, String method,
            String suffix, byte[] body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/task" + suffix))
                .header("Content-Type", SubmitTaskRequest.MEDIA_TYPE).header("X-Internal-Auth", secret)
                .timeout(Duration.ofSeconds(30)).method(method, HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    private static byte[] joinedDrain(HttpClient client, int port, String secret, TaskRequest task) throws Exception {
        var response = send(client, port, secret, "DELETE", "/" + task.getAttempt().getTaskId(),
                CanonicalTaskAdmissionSeals.create(task).toByteArray());
        assertThat(response.statusCode()).isEqualTo(200);
        byte[] compact = response.body();
        var drain = CanonicalExecutionDrainReports.decode(compact, task.getAttempt());
        assertThat(drain.getExecutionDrainState()).isEqualTo(
                ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
        return compact;
    }

    private static void persistTerminalAndDrain(DataSource db, TaskRequest task, CompactionStageCodec.Work work,
            TaskStateEvent issuance, TaskStatusReport terminal, TaskReport report, CompactionStage.Receipt receipt,
            byte[] compact) {
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        var output = new TaskStateEvent.CompactionOutput(work.attempt().attemptId(), receipt.outputInventorySha256(),
                receipt.receiptReference(), receipt.outputFiles(), receipt.outputBytes(), report.toByteArray());
        var event = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(),
                owner.getOwnerId()), issuance.queryId(), issuance.taskId(), issuance.workerId(), "FINISHED", 0,
                terminal.reportSequence(), null,
                new TaskStateEvent.ReportAuthority(owner.getOwnerIncarnation(), owner.getFencingToken(), output));
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            journal.appendTaskEventSync(event);
            journal.retainJoinedTaskDrain(issuance.queryId(), issuance.taskId(), owner.getOwnerIncarnation(),
                    owner.getFencingToken(), Sha256Digests.sha256Hex(attempt.toByteArray()), compact);
        }
    }

    private static List<CatalogObjectMembership.ExactReceipt> physicalReceipts(DataSource db,
            IcebergCatalogPublication.Retained retained, IcebergRetainedCompactionPlanningFixture.PlanningContext context,
            CompactionStageRequest request) throws Exception {
        var root = retained.plan().scope().tableRoot();
        var location = IcebergReservedWritePlan.location(context.source().declaration(), root);
        var result = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT uri,bytes,sha256,object_version,state FROM write_commit_reserved_objects
                WHERE fingerprint=? ORDER BY uri COLLATE "C"
                """)) {
            q.setString(1, request.attemptSha256());
            try (var rows = q.executeQuery()) {
                while (rows.next()) {
                    assertThat(rows.getString("state")).isEqualTo("VERIFIED");
                    String uri = rows.getString("uri");
                    result.add(new CatalogObjectMembership.ExactReceipt(uri,
                            location.exactRevision(uri.substring(root.length() + 1), rows.getString("object_version"),
                                    rows.getLong("bytes")), HexFormat.of().formatHex(rows.getBytes("sha256"))));
                }
            }
        }
        return List.copyOf(result);
    }

    private static void verifyPhysical(IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, WireSession wire,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context, CompactionStage.Attempt attempt,
            MaintenanceStageObjectAuthority.Settled settled, List<CatalogObjectMembership.ExactReceipt> outputs,
            Path directory, boolean sorted, boolean deleteAware, List<Long> expectedDeleteRows) throws Exception {
        var receipt = settled.receipt();
        assertThat(outputs).hasSize(deleteAware && expectedDeleteRows.isEmpty() ? 1 : 2);
        var scope = retained.plan().scope();
        var location = IcebergReservedWritePlan.location(context.source().declaration(), scope.tableRoot());
        assertThat(CatalogObjectMembership.retained(scope, outputs.stream()
                .map(output -> output.toMembershipReceipt(scope)).iterator()).digest(scope))
                .isEqualTo(receipt.outputInventorySha256());
        assertThat(outputs.stream().mapToLong(object -> object.revision().sizeBytes()).sum())
                .isEqualTo(receipt.outputBytes());
        byte[] descriptor = null;
        CatalogObjectMembership.ExactReceipt result = null;
        CatalogObjectMembership.ExactReceipt data = null;
        var values = new ArrayList<Long>();
        var schema = first.metadata().schema();
        try (var independent = wire.provider()) {
            var accessor = independent.accessor(location.profile());
            for (var object : outputs) {
                var revision = object.revision();
                byte[] actual;
                try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                    actual = input.readAllBytes();
                }
                assertThat(Sha256Digests.sha256Hex(actual)).isEqualTo(object.sha256());
                if (object.uri().endsWith(".iceberg")) {
                    descriptor = actual;
                    result = object;
                    assertThat(MaintenanceStageObjectAuthority.resultReference(object)).isEqualTo(receipt.receiptReference());
                } else {
                    data = object;
                    var file = Files.createTempFile(directory, "verified-retained-", ".parquet");
                    Files.write(file, actual);
                    try (var rows = Parquet.read(org.apache.iceberg.Files.localInput(file.toFile())).project(schema)
                            .createReaderFunc(t -> GenericParquetReaders.buildReader(schema, t)).build()) {
                        for (var row : rows) values.add((Long) ((Record) row).getField("id"));
                    } finally {
                        Files.deleteIfExists(file);
                    }
                }
            }
        }
        if (deleteAware) {
            assertThat(values).containsExactlyElementsOf(expectedDeleteRows);
            assertThat(result).isNotNull();
            assertThat(descriptor).isNotNull();
            assertThat(settled.result()).isEqualTo(result);
            var reopened = IcebergCompactionResult.reopen(attempt, scope, settled, descriptor,
                    first.metadata().spec(), () -> {});
            if (expectedDeleteRows.isEmpty()) {
                assertThat(data).isNull();
                assertThat(settled.data()).isEmpty();
                assertThat(reopened).isEmpty();
            } else {
                assertThat(data).isNotNull();
                assertThat(settled.data()).containsExactly(data);
                assertThat(reopened).hasSize(1);
                var output = reopened.get(0);
                assertThat(output.location()).isEqualTo(data.uri());
                assertThat(output.fileSizeInBytes()).isEqualTo(data.revision().sizeBytes());
                assertThat(output.recordCount()).isEqualTo(expectedDeleteRows.size());
            }
            var measured = new String(descriptor, StandardCharsets.UTF_8).lines().findFirst().orElseThrow();
            assertThat(measured).endsWith("\t" + (expectedDeleteRows.size() + 1) + "\t" + expectedDeleteRows.size());
            return;
        }
        if (sorted) {
            assertThat(values).containsExactly(9L, 7L);
        } else {
            assertThat(values).containsExactlyInAnyOrder(7L, 9L);
        }
        assertThat(descriptor).isNotNull();
        assertThat(result).isNotNull();
        assertThat(data).isNotNull();
        // This is the actual original catalog owner's independently reopened settled physical result.
        assertThat(settled.result()).isEqualTo(result);
        assertThat(settled.data()).containsExactly(data);
        var reopened = IcebergCompactionResult.reopen(attempt, scope, settled, descriptor,
                first.metadata().spec(), () -> {});
        assertThat(reopened).hasSize(1);
        var parsed = reopened.get(0);
        var sdkOracle = (DataFile) JsonUtil.parse(new String(descriptor, StandardCharsets.UTF_8),
                node -> ContentFileParser.fromJson(node, first.metadata().spec()));
        assertThat(ContentFileParser.toJson(parsed, first.metadata().spec()))
                .isEqualTo(ContentFileParser.toJson(sdkOracle, first.metadata().spec()));
        assertThat(parsed.location()).isEqualTo(data.uri());
        assertThat(parsed.fileSizeInBytes()).isEqualTo(data.revision().sizeBytes());
        assertThat(parsed.recordCount()).isEqualTo(2);
        if (sorted) assertThat(parsed.sortOrderId()).isEqualTo(first.metadata().sortOrder().orderId());
    }
}
