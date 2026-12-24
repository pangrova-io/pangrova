package org.pangrova.testing.integration.control.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher;
import org.pangrova.coordinator.scheduler.contract.ManagedFilePreparationTransport;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.enums.ExecutionOwnerLossReason;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.file.StageExactPublicationResource;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.copy.CopySourceReadClient;
import org.pangrova.worker.copy.SourceObjectAccess;
import org.pangrova.worker.copy.StagePreparationHost;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.resource.tenant.TenantResourceQuota;

import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual membership → exact private scheduler issuance → Java mTLS Worker → original OSS and V214 join. */
class StageRegisteredPreparationIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final long MEMORY = 128L * 1024 * 1024;
    private static final String MIME = "application/octet-stream";
    @TempDir Path directory;

    @Test
    void registeredActualStageHostIsSelectedBeforeDurableIssuanceAndJoinsTheRealWorker() throws Exception {
        registeredPreparation(false);
    }

    @Test
    void originalIssuedPredecessorIsReopenedAndActuallyClosedBeforeReplacementDispatch() throws Exception {
        registeredPreparation(true);
    }

    private void registeredPreparation(boolean recoverPredecessor) throws Exception {
        DataSource db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider();
                var tls = new TestTlsAuthority(directory);
                var worker = new StageExactWorkerAdmissionIntegrationTest.WorkerOwner(directory)) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var bytes = new byte[]{7, 19, 31};
            var accessor = uploader.accessor(incoming.profile());
            var original = accessor.putReservedRevision(incoming, "file.bin", new ByteArrayInputStream(bytes),
                    bytes.length, null);
            var source = new StageImportManifest.Source("file.bin", original.versionId(),
                    accessor.statRevision(incoming, original).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, destination,
                    incoming.profile().name(), List.of(source));
            worker.tracker.setQuota("tenant", new TenantResourceQuota(
                    StageImportManifest.preparationHeapBytes(bytes.length, false), 1));
            exercise(db, opened, source, content, http, incoming, tls, worker, recoverPredecessor);
        }
    }

    private void exercise(DataSource db, StageOriginalLateReceiptIntegrationTest.OpenedManifest opened,
            StageImportManifest.Source source, BlobObjectId content, StageExactOssFixture http,
            ObjectLocation incoming, TestTlsAuthority tls,
            StageExactWorkerAdmissionIntegrationTest.WorkerOwner worker, boolean recoverPredecessor) throws Exception {
        try (var control = new CoordinatorFixture(db, opened, incoming)) {
            var workerIdentity = tls.issue("worker", "localhost", false);
            var coordinatorIdentity = tls.issue("coordinator", "localhost", false);
            String secret = UUID.randomUUID().toString();
            var client = CopySourceReadClient.forLoopbackTest(control.url(), control.secret);
            Function<StorageType, ObjectStoreAccessorProvider> providers = type -> {
                if (type != StorageType.OSS) throw new IllegalArgumentException("Fixture provider");
                try {
                    return http.provider();
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            };
            var file = StageExactJoinedTaskIntegrationTest.exactFile(incoming.profile().endpoint(),
                    directory.resolve("drafts"), MEMORY);
            var leases = StagePreparationHost.openExact(file, client, StageExactJoinedTaskIntegrationTest.exactFactories(),
                    SourceObjectAccess.forLoopbackTest(providers), providers);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                    0, "localhost", 0, secret, "grpc", new WorkerHttpServer.CopyTaskTls(
                    workerIdentity.certificateChain(), workerIdentity.privateKey(), tls.root())),
                    worker.manager, TestExchangeTransport.INSTANCE, null, null, null, leases);
            try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(), secret);
                 var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 50, 24, 1000))) {
                remote.configureCopyTaskTls(new ShuffleTlsConfig(coordinatorIdentity.certificateChain(),
                        coordinatorIdentity.privateKey(), tls.root(), "localhost"));
                remote.setControlEpochSupplier(() -> 1L);
                var anchors = new JdbcExecutionAnchorStore(db);
                remote.setExecutionOwnerResolver(execution -> anchors.current(execution)
                        .map(current -> new ExecutionOwnerIdentity(current.ownerId(), current.ownerIncarnation(),
                                current.fencingToken())).orElse(null));
                assertThat(server.stagePreparationCapability()).isEmpty();
                server.start();
                var registered = new JdbcWorkerRegistry(db);
                var workers = new WorkerManager(registered);
                // Ordinary port-only membership fixture is not a Stage producer.
                workers.registerWorker(workerInfo("port-only", 9443, new WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString()), null));
                var transport = new IssuedTransport(remote, control, opened, content);
                var planner = new StageImportPreparationDispatcher(opened.store(), journal, workers,
                        transport, () -> 1L);
                assertThatThrownBy(() -> planner.prepareExact(opened.manifest(), source, USER, opened.owner()))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("No matching private Stage");
                assertThat(issuedCount(db, opened.manifest())).isZero();
                int beforeIncompatible = http.requestCount();
                // Both are actual running Stage Java hosts with the very same backend,
                // but their installed source policies cannot accept this immutable source.
                try (var small = policyHost(tls, client, providers, incoming, secret, "a-small", 2, MIME);
                     var wrongMime = policyHost(tls, client, providers, incoming, secret, "b-mime",
                             MEMORY, "image/png")) {
                    var smallCapability = small.register(registered);
                    var mimeCapability = wrongMime.register(registered);
                    assertThat(smallCapability.maxSourceBytes()).isEqualTo(2);
                    assertThat(mimeCapability.allowedMimeTypes()).containsExactly("image/png");
                    assertThat(smallCapability.backendSha256()).isEqualTo(opened.manifest().backendSha256());
                    assertThat(mimeCapability.backendSha256()).isEqualTo(opened.manifest().backendSha256());
                    workers.loadFromRegistry();
                    assertThatThrownBy(() -> planner.prepareExact(opened.manifest(), source, USER, opened.owner()))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("No matching private Stage");
                    assertThat(issuedCount(db, opened.manifest())).isZero();
                    assertThat(http.requestCount()).isEqualTo(beforeIncompatible);
                    assertThat(control.wire.get()).isNull();

                    StagePreparationCapability capability = server.stagePreparationCapability().orElseThrow();
                    assertThat(capability.matches(StagePublicationMode.EXACT_VERSIONED,
                            opened.manifest().backendSha256())).isTrue();
                    assertThat(capability.maxSourceBytes()).isEqualTo(MEMORY);
                    assertThat(capability.allowedMimeTypes()).containsExactly(MIME);
                    registered.register(newSnapshot("worker", server, worker, capability));
                    // Restore the actual durable membership, as on Coordinator failover.
                    // Incompatible hosts sort earlier at equal load, but are not eligible.
                    workers.loadFromRegistry();
                    if (recoverPredecessor) {
                        int before = http.requestCount();
                        var drain = new AtomicReference<SchedulerCancelResult>();
                        var interruptedTransport = new ManagedFilePreparationTransport() {
                            @Override public SourcePreparationResult prepareManagedFile(
                                    PrepareStageImportRequest request, Target target) {
                                // The original issuance and nonce have committed, but no Worker request was sent.
                                throw new IllegalStateException("fixture stops before original Worker send");
                            }
                            @Override public CompletableFuture<SchedulerCancelResult> recoverTaskDrain(
                                    TaskStateEvent issued) {
                                return remote.recoverTaskDrain(issued).thenApply(result -> {
                                    drain.set(result);
                                    return result;
                                });
                            }
                        };
                        var recovery = new StageImportPreparationDispatcher(opened.store(), journal, workers,
                                interruptedTransport, () -> 1L);
                        assertThatThrownBy(() -> recovery.prepareExact(opened.manifest(), source, USER, opened.owner()))
                                .hasMessageContaining("fixture stops before original Worker send");
                        assertThat(issuedCount(db, opened.manifest())).isOne();
                        assertThat(opened.store().openAttempts(opened.manifest().importId(),
                                opened.manifest().sha256(), USER, opened.owner())).hasSize(1);
                        recovery.recoverPredecessors(opened.manifest(), USER, opened.owner());
                        assertThat(drain.get()).isNotNull();
                        assertThat(drain.get().isSuccess()).isTrue();
                        assertThat(drain.get().executionDrainReceipt().getExecutionDrainState()).isEqualTo(
                                org.pangrova.protocol.v2.ExecutionDrainState
                                        .EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
                        assertThat(opened.store().openAttempts(opened.manifest().importId(),
                                opened.manifest().sha256(), USER, opened.owner())).isEmpty();
                        assertThat(http.requestCount()).isEqualTo(before);
                    }
                    var selected = planner.prepareExact(opened.manifest(), source, USER, opened.owner());
                    assertThat(selected.object()).isEqualTo(content);
                    assertThat(selected.revision().scopeSha256()).isEqualTo(capability.backendSha256());
                    assertThat(issuedCount(db, opened.manifest())).isEqualTo(recoverPredecessor ? 2 : 1);
                    assertThat(control.wire.get().scope().workerId()).isEqualTo("worker");
                    worker.requireReleased();
                    small.owner().requireReleased();
                    wrongMime.owner().requireReleased();
                }
            } finally {
                server.stop();
            }
        }
    }

    private InstalledPolicyHost policyHost(TestTlsAuthority tls, CopySourceReadClient client,
            Function<StorageType, ObjectStoreAccessorProvider> providers, ObjectLocation incoming, String secret,
            String workerId, long maxBytes, String mimeType) throws Exception {
        var owner = new StageExactWorkerAdmissionIntegrationTest.WorkerOwner(directory.resolve(workerId), workerId);
        try {
            var identity = tls.issue(workerId, "localhost", false);
            var base = StageExactJoinedTaskIntegrationTest.exactFile(incoming.profile().endpoint(),
                    directory.resolve(workerId).resolve("drafts"), maxBytes);
            var properties = new java.util.HashMap<>(base.properties());
            properties.put("file.stage-import.allowed-mime-types", mimeType);
            var leases = StagePreparationHost.openExact(new FileStorageConfig(properties), client,
                    StageExactJoinedTaskIntegrationTest.exactFactories(),
                    SourceObjectAccess.forLoopbackTest(providers), providers);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                    0, "localhost", 0, secret, "grpc", new WorkerHttpServer.CopyTaskTls(
                    identity.certificateChain(), identity.privateKey(), tls.root())),
                    owner.manager, TestExchangeTransport.INSTANCE, null, null, null, leases);
            try {
                server.start();
                return new InstalledPolicyHost(workerId, owner, server);
            } catch (Exception | Error failure) {
                server.stop();
                throw failure;
            }
        } catch (Exception | Error failure) {
            owner.close();
            throw failure;
        }
    }

    private record InstalledPolicyHost(String workerId, StageExactWorkerAdmissionIntegrationTest.WorkerOwner owner,
                                       WorkerHttpServer server) implements AutoCloseable {
        StagePreparationCapability register(JdbcWorkerRegistry registry) {
            var capability = server.stagePreparationCapability().orElseThrow();
            registry.register(newSnapshot(workerId, server, owner, capability));
            return capability;
        }

        @Override public void close() throws Exception {
            try {
                server.stop();
            } finally {
                owner.close();
            }
        }
    }

    private static org.pangrova.coordination.api.membership.WorkerSnapshot newSnapshot(String workerId,
            WorkerHttpServer server, StageExactWorkerAdmissionIntegrationTest.WorkerOwner worker,
            StagePreparationCapability stage) {
        long now = System.currentTimeMillis();
        var identity = worker.manager.workerExecutionIdentity();
        return new org.pangrova.coordination.api.membership.WorkerSnapshot(workerId, "localhost", server.getPort(),
                0, 2, null, List.of(), "NONE", 0, 0, MEMORY, now, now, 0, null,
                org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                        StageWorkerRegistrationIntegrationTest.actualNativeCatalogue()), server.getCopyTaskTlsPort(),
                identity.admissionDomainId(), identity.incarnationId(), null, false, stage);
    }

    private static WorkerInfo workerInfo(String name, int port, WorkerExecutionIdentity identity,
            StagePreparationCapability stage) {
        return new WorkerInfo(name, "worker.test", 8080, 0, 0, HealthState.ACTIVE, MemoryPressure.NONE, 0,
                0, MEMORY, Instant.now(), 0, null, 2, null, List.of(), null,
                StageWorkerRegistrationIntegrationTest.actualNativeCatalogue(), port, identity, null, false, stage);
    }

    private static int issuedCount(DataSource db, StageImportManifest manifest) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT COUNT(*) FROM task_state_journal WHERE query_id=? AND state='SCHEDULED'")) {
            query.setString(1, manifest.executionId());
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }

    /** The existing authorized source projection fixture observes the actual scheduler's newly issued request. */
    private record IssuedTransport(RemoteTaskDispatcher actual, CoordinatorFixture control,
                                   StageOriginalLateReceiptIntegrationTest.OpenedManifest opened,
                                   BlobObjectId content) implements ManagedFilePreparationTransport {
        @Override
        public SourcePreparationResult prepareManagedFile(PrepareStageImportRequest request, Target target) {
            var wire = request.source();
            var scope = wire.scope();
            var attempt = new StageImportAccess.Attempt(scope.executionId(), scope.taskId(), scope.workerId(),
                    scope.workerAdmissionDomain(), scope.workerIncarnation(), scope.ownerId(), scope.ownerIncarnation(),
                    scope.ownerFencingToken(), scope.controlEpoch(), scope.deadlineEpochMs(), wire.admissionSha256(),
                    scope.publicationMode(), scope.cleanupOnly());
            var admitted = new StageImportAccess.Request(scope.importId(), scope.manifestSha256(), scope.sourceSha256(),
                    attempt, new StageImportAccess.Ticket(wire.nonce()));
            var receipt = new StageImportManifest.CopyReceipt(scope.sourceSha256(), content,
                    opened.manifest().backendSha256(), MIME);
            control.attempt.set(new StageOriginalLateReceiptIntegrationTest.Attempt(opened.jobs(), opened.store(),
                    opened.manifest(), opened.owner(), admitted, receipt));
            control.wire.set(wire);
            return actual.prepareManagedFile(request, target);
        }

        @Override public CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued) {
            return actual.recoverTaskDrain(issued);
        }
    }

    private static final class CoordinatorFixture implements AutoCloseable {
        private final AuthenticationManager auth = new AuthenticationManager(List.of());
        private final String secret = UUID.randomUUID().toString();
        private final AtomicReference<StageOriginalLateReceiptIntegrationTest.Attempt> attempt = new AtomicReference<>();
        private final AtomicReference<StageImportSourceHttp.Request> wire = new AtomicReference<>();
        private final Server server;

        CoordinatorFixture(DataSource db, StageOriginalLateReceiptIntegrationTest.OpenedManifest opened,
                ObjectLocation incoming) throws Exception {
            var resources = new ResourceConfig();
            resources.register(new AuthenticationFilter(auth, secret));
            var anchors = new JdbcExecutionAnchorStore(db);
            resources.register(new StageExactPublicationResource(opened.store(), execution -> anchors.current(execution)
                    .orElseThrow(() -> new ExecutionOwnerLostException(ExecutionOwnerLossReason.ABSENT))));
            resources.register(new StageExactJoinedTaskIntegrationTest.SourceProjection(attempt::get, wire::get, incoming));
            resources.register(CoordinatorExceptionMapper.class);
            resources.register(JacksonFeature.class);
            resources.register(new ContextResolver<ObjectMapper>() {
                @Override public ObjectMapper getContext(Class<?> type) { return JsonMapperFactory.create(); }
            });
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            handler.addServlet(new ServletHolder(new ServletContainer(resources)), "/*");
            server = EmbeddedHttpServerFactory.create(new InetSocketAddress("127.0.0.1", 0), handler, 16);
            try {
                server.start();
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        String url() { return "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server); }

        @Override public void close() throws Exception {
            try {
                server.stop();
            } finally {
                auth.close();
            }
        }
    }
}
