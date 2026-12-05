package org.pangrova.testing.integration.control.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.scheduler.preparation.ManagedFilePreparationTransport;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.oss.blob.OssObjectStoreAccessorProvider;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.enums.ExecutionOwnerLossReason;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.file.StageExactPublicationResource;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.copy.CopySourceReadClient;
import org.pangrova.worker.copy.CopyStageLeases;
import org.pangrova.worker.copy.SourceObjectAccess;
import org.pangrova.worker.copy.StagePreparationHost;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.tenant.TenantResourceQuota;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.TenantExecutionQuotaEnforcer;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;

import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual authenticated Worker mTLS ingress and node/tenant owner over the privately qualified exact Stage producer. */
@Execution(ExecutionMode.SAME_THREAD)
class StageExactWorkerAdmissionIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final long NODE_BYTES = 128L * 1024 * 1024;
    @TempDir Path directory;

    @Test
    void duplicateExactManagedTaskSharesOneRealNodeAndTenantOwnerAndReplaysTerminalResult() throws Exception {
        run(false);
    }

    @Test
    void cancelledExactManagedTaskDoesNotReleaseNodeTenantOrClaimExitBeforeActualProviderJoins() throws Exception {
        run(true);
    }

    @Test
    void actualMutualTlsJoinedWorkerCompletesPrivatePollerFreezeWithoutRepeatingProviderWrites() throws Exception {
        run(false, directory.resolve("private-poller-keys"));
    }

    @Test
    void installedExactOnlyHostUsesSharedStorageWithoutOpeningAnyProviderObject() throws Exception {
        try (var http = new StageExactOssFixture(directory)) {
            var file = StageExactJoinedTaskIntegrationTest.exactFile(http.location("managed").profile().endpoint(),
                    directory.resolve("worker-drafts"), NODE_BYTES);
            var client = new CopySourceReadClient("https://coordinator.example.test", "fixture-secret");
            try (var leases = StagePreparationHost.openExact(file, client)) {
                assertThat(leases.supportsNativeInputs()).isFalse();
                assertThat(http.requestCount()).isZero();
            }
        }
    }

    private void run(boolean cancel) throws Exception {
        run(cancel, null);
    }

    private void run(boolean cancel, Path pollerKeys) throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider();
                var tls = new TestTlsAuthority(directory); var worker = new WorkerOwner(directory)) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var accessor = uploader.accessor(incoming.profile());
            var bytes = new byte[]{11, 22, 33};
            String name = "media/source file.bin";
            var original = accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(bytes),
                    bytes.length, null);
            accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, null);
            var source = new StageImportManifest.Source(name, original.versionId(),
                    accessor.statRevision(incoming, original).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), source, content, 120_000, false,
                    worker.manager.workerExecutionIdentity().toProto());
            var request = StageExactJoinedTaskIntegrationTest.request(issued);
            long heap = request.preparation().getResourceGrant().getJvmHeapBytes();
            worker.tracker.setQuota("tenant", new TenantResourceQuota(heap, 1));
            String coordinatorSecret = UUID.randomUUID().toString();
            try (var auth = new AuthenticationManager(List.of())) {
                var resources = new ResourceConfig();
                resources.register(new AuthenticationFilter(auth, coordinatorSecret));
                var anchor = new JdbcExecutionAnchorStore(db);
                resources.register(new StageExactPublicationResource(issued.attempt().store(),
                        execution -> anchor.current(execution).orElseThrow(
                                () -> new ExecutionOwnerLostException(ExecutionOwnerLossReason.ABSENT))));
                resources.register(new StageExactJoinedTaskIntegrationTest.SourceProjection(
                        issued, request.source(), incoming));
                resources.register(CoordinatorExceptionMapper.class);
                resources.register(JacksonFeature.class);
                resources.register(new ContextResolver<ObjectMapper>() {
                    @Override public ObjectMapper getContext(Class<?> type) { return JsonMapperFactory.create(); }
                });
                var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
                handler.setContextPath("/");
                handler.addServlet(new ServletHolder(new ServletContainer(resources)), "/*");
                var coordinator = EmbeddedHttpServerFactory.create(new InetSocketAddress("127.0.0.1", 0),
                        handler, 16);
                try {
                    coordinator.start();
                    var client = CopySourceReadClient.forLoopbackTest("http://127.0.0.1:"
                            + EmbeddedHttpServerFactory.getPort(coordinator), coordinatorSecret);
                    Function<StorageType, ObjectStoreAccessorProvider> providers = type -> {
                        if (type != StorageType.OSS) throw new IllegalArgumentException("Fixture provider");
                        return provider(http);
                    };
                    var file = StageExactJoinedTaskIntegrationTest.exactFile(incoming.profile().endpoint(),
                            directory.resolve("worker-drafts"), NODE_BYTES);
                    var leases = StagePreparationHost.openExact(file, client,
                            StageExactJoinedTaskIntegrationTest.exactFactories(),
                            SourceObjectAccess.forLoopbackTest(providers), providers);
                    exerciseLeased(db, http, tls, worker, issued, request, content, leases, cancel, pollerKeys);
                } finally {
                    coordinator.stop();
                }
            }
        }
    }

    private static OssObjectStoreAccessorProvider provider(StageExactOssFixture http) {
        try {
            return http.provider();
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot open isolated official SDK provider", failure);
        }
    }

    private static void exerciseLeased(DataSource db, StageExactOssFixture http, TestTlsAuthority tls,
            WorkerOwner worker, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            PrepareStageImportRequest request, BlobObjectId content, CopyStageLeases leases,
            boolean cancel, Path pollerKeys) throws Exception {
        try (leases) {
            assertThat(leases.supportsNativeInputs()).isFalse();
            exercise(db, http, tls, worker, issued, request, content, leases, cancel, pollerKeys);
        }
    }

    private static void exercise(DataSource db, StageExactOssFixture http, TestTlsAuthority tls,
            WorkerOwner worker, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            PrepareStageImportRequest request, BlobObjectId content, CopyStageLeases leases,
            boolean cancel, Path pollerKeys) throws Exception {
        var serverIdentity = tls.issue("worker", "localhost", false);
        var coordinatorIdentity = tls.issue("coordinator", "localhost", false);
        String secret = UUID.randomUUID().toString();
        var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                0, "localhost", 0, secret, "grpc", new WorkerHttpServer.CopyTaskTls(
                serverIdentity.certificateChain(), serverIdentity.privateKey(), tls.root())),
                worker.manager, TestExchangeTransport.INSTANCE, null, null, null, leases);
        var client = HttpClient.newBuilder().sslContext(PemMutualTls.context(coordinatorIdentity.certificateChain(),
                coordinatorIdentity.privateKey(), tls.root())).connectTimeout(Duration.ofSeconds(10)).build();
        try (var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                new NoOpTracingProvider(), secret)) {
            dispatcher.configureCopyTaskTls(new ShuffleTlsConfig(coordinatorIdentity.certificateChain(),
                    coordinatorIdentity.privateKey(), tls.root(), "localhost"));
            dispatcher.setControlEpochSupplier(() -> 1L);
            var anchors = new JdbcExecutionAnchorStore(db);
            dispatcher.setExecutionOwnerResolver(execution -> anchors.current(execution)
                    .map(current -> new ExecutionOwnerIdentity(current.ownerId(), current.ownerIncarnation(),
                            current.fencingToken())).orElse(null));
            try {
                assertThat(server.stagePreparationCapability()).isEmpty();
                server.start();
                assertThat(server.stagePreparationCapability()).contains(new StagePreparationCapability(
                        StagePublicationMode.EXACT_VERSIONED, issued.attempt().manifest().backendSha256(), NODE_BYTES,
                        Set.of("application/octet-stream")));
                var target = new ManagedFilePreparationTransport.Target("worker", "localhost",
                        server.getCopyTaskTlsPort(), worker.manager.workerExecutionIdentity());
                runDispatched(db, http, worker, issued, request, content, cancel,
                        new DispatcherConnection(dispatcher, target, client, secret));
                // The ordinary owner lifecycle now yields its exact live anchor.
                // A previously accepted result does not authorize a new transfer under an absent owner.
                int providerRequests = http.requestCount();
                if (pollerKeys == null) {
                    assertThat(anchors.yield(issued.attempt().owner())).isTrue();
                } else {
                    freezeActualJoinedWorker(db, http, issued, anchors, pollerKeys);
                }
                assertThatThrownBy(() -> dispatcher.prepareManagedFile(request, target))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("requires current private Worker transport");
                assertThat(http.requestCount()).isEqualTo(providerRequests);
            } finally {
                server.stop();
            }
        }
    }

    private static void freezeActualJoinedWorker(DataSource db, StageExactOssFixture http,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, JdbcExecutionAnchorStore anchors,
            Path pollerKeys) throws Exception {
        var attempt = issued.attempt();
        var destination = StageExactJoinedTaskIntegrationTest.exactDestination(http.location("managed")
                .profile().endpoint());
        var generations = StageExactIntentFixture.generations(pollerKeys);
        try (var keys = generations.first()) {
            var store = StageOriginalLateReceiptIntegrationTest.exactOrchestrationStore(db, destination, keys);
            var ownership = StagePrivateOrchestrationIntegrationTest.actualOwnership(anchors);
            var prep = new StageImportJobService.Preparation() {
                @Override public void recoverPredecessors(StageImportManifest m, UserIdentity actor,
                        ExecutionAnchor anchor) {
                    assertThat(store.openAttempts(m.importId(), m.sha256(), actor, anchor)).isEmpty();
                }
                @Override public void signalCancellation(StageImportManifest m, UserIdentity a, ExecutionAnchor e) {
                    throw new AssertionError("No active predecessor");
                }
                @Override public void cleanupPending(StageImportManifest m, UserIdentity a, ExecutionAnchor e) {
                    throw new AssertionError("Exact is not governed cleanup");
                }
                @Override public StageImportManifest.VerifiedCopy prepare(StageImportManifest m,
                        StageImportManifest.Source source, UserIdentity a, ExecutionAnchor e) {
                    throw new AssertionError("Exact is not governed preparation");
                }
                // Default prepareExact fails: original already joined and must not prepare a second time.
            };
            try (var service = StagePrivateOrchestrationIntegrationTest.privateService(attempt.jobs(), store, ownership,
                    prep, keys)) {
                assertThat(service.pollOnce()).isOne();
                assertThat(anchors.current(attempt.manifest().executionId())).isEmpty();
                assertThat(service.pollOnce()).isZero();
                var owner = ownership.acquire(attempt.manifest().executionId()).orElseThrow();
                var frozen = store.requireFrozenExactIntent(attempt.manifest().importId(),
                        attempt.manifest().sha256(), USER, owner);
                StageExactIntentFixture.assertNoChild(db, attempt.manifest().importId(), frozen);
                assertThat(ownership.release(owner)).isTrue();
            }
        }
    }

    private record DispatcherConnection(RemoteTaskDispatcher dispatcher, ManagedFilePreparationTransport.Target target,
                                        HttpClient client, String secret) {}

    private static void runDispatched(DataSource db, StageExactOssFixture http, WorkerOwner worker,
            StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued, PrepareStageImportRequest request,
            BlobObjectId content, boolean cancel, DispatcherConnection connection) throws Exception {
        var dispatcher = connection.dispatcher();
        var target = connection.target();
        var client = connection.client();
        String secret = connection.secret();
        String base = "https://localhost:" + target.copyTaskTlsPort();
        var executor = Executors.newFixedThreadPool(2);
        var gate = http.pauseManaged(StageExactOssFixture.ResponseKind.PUT);
        try {
            var active = executor.submit(() -> dispatcher.prepareManagedFile(request, target));
            assertThat(gate.awaitEntered(15)).isTrue();
            worker.requireOwned(request.preparation().getResourceGrant().getJvmHeapBytes());
            if (cancel) {
                var pending = client.send(sealRequest(base, secret, request), HttpResponse.BodyHandlers.ofByteArray());
                assertThat(pending.statusCode()).isEqualTo(202);
                worker.requireOwned(request.preparation().getResourceGrant().getJvmHeapBytes());
                gate.release();
                var failed = active.get(20, TimeUnit.SECONDS);
                requireCancelled(db, issued, failed);
                int providerRequests = http.requestCount();
                assertThat(dispatcher.prepareManagedFile(request, target)).isEqualTo(failed);
                assertThat(http.requestCount()).isEqualTo(providerRequests);
            } else {
                var duplicate = executor.submit(() -> dispatcher.prepareManagedFile(request, target));
                worker.requireOwned(request.preparation().getResourceGrant().getJvmHeapBytes());
                gate.release();
                var result = active.get(20, TimeUnit.SECONDS);
                assertThat(duplicate.get(20, TimeUnit.SECONDS)).isEqualTo(result);
                StageExactJoinedTaskIntegrationTest.requireJoined(db, issued, request, result, content, null);
                int providerRequests = http.requestCount();
                assertThat(dispatcher.prepareManagedFile(request, target)).isEqualTo(result);
                assertThat(http.requestCount()).isEqualTo(providerRequests);
            }
            var drained = client.send(sealRequest(base, secret, request), HttpResponse.BodyHandlers.ofByteArray());
            assertThat(drained.statusCode()).isEqualTo(200);
            var receipt = TaskReport.parseFrom(drained.body());
            assertThat(receipt.getAttempt()).isEqualTo(request.preparation().getAttempt());
            assertThat(receipt.getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
            assertThat(receipt.getState()).isEqualTo(TaskState.TASK_STATE_CANCELLED);
            worker.requireReleased();
            assertThat(http.writes()).isEqualTo(3);
        } finally {
            gate.release();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static HttpRequest sealRequest(String base, String secret, PrepareStageImportRequest request) {
        return HttpRequest.newBuilder(URI.create(base + "/v1/task/" + request.preparation().getAttempt().getTaskId()))
                .header("Content-Type", "application/x-protobuf").header("X-Internal-Auth", secret)
                .timeout(Duration.ofSeconds(20)).method("DELETE",
                        HttpRequest.BodyPublishers.ofByteArray(request.admissionSeal().toByteArray())).build();
    }

    private static void requireCancelled(DataSource db, StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued,
            SourcePreparationResult failed) throws Exception {
        assertThat(failed.getIoJoined()).isTrue();
        assertThat(failed.hasSource()).isFalse();
        assertThat(failed.getError().getErrorClass()).isEqualTo(ErrorClass.ERROR_CLASS_CANCELLED);
        var attempt = issued.attempt();
        attempt.store().join(attempt.request(), failed.toByteArray(), false, USER, attempt.owner());
        assertThat(attempt.store().exactSelection(attempt.request(), USER, attempt.owner())).isEmpty();
        var state = attempt.store().read(attempt.manifest().importId(), attempt.manifest().sha256(),
                USER, attempt.owner());
        assertThat(state.prepared()).containsExactly(attempt.receipt());
        assertThat(state.joinedSources()).isEmpty();
        assertThat(state.published()).isEmpty();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(a.publication_id),count(v.publication_id),count(j.candidate_publication_id)
                FROM stage_import_exact_publication_reservations r
                LEFT JOIN stage_import_exact_publication_acks a USING(publication_id)
                LEFT JOIN stage_import_exact_publication_verifications v USING(publication_id)
                LEFT JOIN stage_import_exact_joined_selections j ON j.candidate_publication_id=r.publication_id
                WHERE r.import_id=?
                """)) {
            query.setObject(1, attempt.manifest().importId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isOne();
                assertThat(rows.getLong(2)).isZero();
                assertThat(rows.getLong(3)).isZero();
            }
        }
    }

    static final class WorkerOwner implements AutoCloseable {
        private final ProcessIncarnationStore incarnation;
        private final NodeMemoryPool node;
        final TenantResourceTracker tracker = new TenantResourceTracker();
        private final TenantExecutionQuotaEnforcer quota = new TenantExecutionQuotaEnforcer(tracker);
        private final List<TaskStatusReport> nativeReports = new CopyOnWriteArrayList<>();
        final TaskManager manager;

        WorkerOwner(Path directory) {
            this(directory, "worker");
        }

        WorkerOwner(Path directory, String workerId) {
            incarnation = ProcessIncarnationStore.open(directory.resolve("worker-admission"));
            node = new RootMemoryPool("stage", NODE_BYTES).createNodePool("stage-worker", NODE_BYTES);
            var resources = new ResourceManager(new MemoryArbitrator(NODE_BYTES, 0, tracker),
                    new ThreadBudgetTracker(8, 4, 2), new SpillManager());
            // Actual Native executor is installed but must never create a task in this Java-only
            // preparation proof; no Native runtime or fake Native success/result is supplied.
            manager = new TaskManager(new TaskManagerContext(nativeReports::add, new NativeTaskExecutor(),
                    new MemoryRefs(resources, node, null),
                    new TransportRefs(null, null, TestExchangeTransport.INSTANCE),
                    Executors.newSingleThreadExecutor()), workerId, 0.0, incarnation,
                    org.pangrova.worker.task.TaskLifecycleMetrics.disabled());
            manager.setQuotaEnforcer(quota);
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(1);
        }

        void requireOwned(long heap) {
            assertThat(node.getUsedBytes()).isEqualTo(heap);
            assertThat(quota.getTenantActiveQueryCount("tenant")).isOne();
            assertThat(quota.getTenantMemoryUsage("tenant")).isEqualTo(heap);
            assertThat(nativeReports).isEmpty();
        }

        void requireReleased() {
            assertThat(node.getUsedBytes()).isZero();
            assertThat(node.getDoubleReleaseCount()).isZero();
            assertThat(quota.getTenantActiveQueryCount("tenant")).isZero();
            assertThat(quota.getTenantMemoryUsage("tenant")).isZero();
            assertThat(nativeReports).isEmpty();
        }

        @Override public void close() {
            incarnation.closeAfterDrain(manager::close);
        }
    }
}
