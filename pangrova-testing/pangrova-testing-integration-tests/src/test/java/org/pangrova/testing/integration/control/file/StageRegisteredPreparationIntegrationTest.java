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
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher.PreparationJournal;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual membership → exact private scheduler issuance → Java mTLS Worker → original OSS and Meta join. */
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
            int plain;
            int secure;
            try (var first = new java.net.ServerSocket(0); var second = new java.net.ServerSocket(0)) {
                plain = first.getLocalPort();
                secure = second.getLocalPort();
            }
            try (var db = new MetaExactIssuer(directory, destination, "worker",
                    worker.manager.workerExecutionIdentity().toProto(), plain, secure, MEMORY)) {
                var opened = db.open(incoming.profile().name(), List.of(source));
                worker.manager.observeControlEpoch(db.meta.epoch());
                worker.tracker.setQuota("tenant", new TenantResourceQuota(
                        StageImportManifest.preparationHeapBytes(bytes.length, false), 1));
                exercise(db, opened, source, content, http, incoming, tls, worker, recoverPredecessor);
            }
        }
    }

    private void exercise(MetaExactIssuer db, MetaExactIssuer.Opened opened,
            StageImportManifest.Source source, BlobObjectId content, StageExactOssFixture http,
            ObjectLocation incoming, TestTlsAuthority tls,
            StageExactWorkerAdmissionIntegrationTest.WorkerOwner worker, boolean recoverPredecessor) throws Exception {
        try (var control = new CoordinatorFixture(db, incoming)) {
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
                    db.httpPort, "localhost", 0, secret, "grpc", new WorkerHttpServer.CopyTaskTls(
                    workerIdentity.certificateChain(), workerIdentity.privateKey(), tls.root(), db.tlsPort)),
                    worker.manager, TestExchangeTransport.INSTANCE, null, null, null, leases);
            try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(), secret)) {
                var journal = new ObservedIssuance(db.role.journal());
                remote.configureCopyTaskTls(new ShuffleTlsConfig(coordinatorIdentity.certificateChain(),
                        coordinatorIdentity.privateKey(), tls.root(), "localhost"));
                remote.setControlEpochSupplier(db.meta::epoch);
                var anchors = db.meta.anchors();
                remote.setExecutionOwnerResolver(execution -> anchors.current(execution)
                        .map(current -> new ExecutionOwnerIdentity(current.ownerId(), current.ownerIncarnation(),
                                current.fencingToken())).orElse(null));
                assertThat(server.stagePreparationCapability()).isEmpty();
                server.start();
                var registered = new InMemoryWorkerRegistry(db);
                var ineligible = new WorkerManager(registered);
                // Ordinary port-only membership fixture is not a Stage producer.
                ineligible.registerWorker(workerInfo("port-only", 9443, new WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString()), null));
                var transport = new IssuedTransport(remote, control, db, opened, content);
                var manifest = opened.manifest();
                var initial = db.meta.stageRevision(manifest.importId(), opened.owner());
                var incompatible = new StageImportPreparationDispatcher(db.role.publication(), ineligible,
                        transport, db.meta::epoch, java.util.Optional.empty(), journal);
                assertThatThrownBy(() -> incompatible.prepareExact(opened.manifest(), source, USER, opened.owner()))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("No matching private Stage");
                assertThat(db.meta.stageRevision(manifest.importId(), opened.owner())).isEqualTo(initial);
                assertThat(journal.issued).isEmpty();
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
                    ineligible.loadFromRegistry();
                    assertThatThrownBy(() -> incompatible.prepareExact(opened.manifest(), source, USER, opened.owner()))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("No matching private Stage");
                    assertThat(db.meta.stageRevision(manifest.importId(), opened.owner())).isEqualTo(initial);
                    assertThat(journal.issued).isEmpty();
                    assertThat(http.requestCount()).isEqualTo(beforeIncompatible);
                    assertThat(control.wire.get()).isNull();

                    StagePreparationCapability capability = server.stagePreparationCapability().orElseThrow();
                    assertThat(capability.matches(StagePublicationMode.EXACT_VERSIONED,
                            opened.manifest().backendSha256())).isTrue();
                    assertThat(capability.maxSourceBytes()).isEqualTo(MEMORY);
                    assertThat(capability.allowedMimeTypes()).containsExactly(MIME);
                    var workers = db.meta.stageWorkers();
                    assertThat(workers.getActiveWorkers()).singleElement().satisfies(active -> {
                        assertThat(active.workerExecutionIdentity()).isEqualTo(worker.manager.workerExecutionIdentity());
                        assertThat(active.stagePreparation()).isEqualTo(capability);
                        assertThat(active.httpPort()).isEqualTo(server.getPort());
                        assertThat(active.copyTaskTlsPort()).isEqualTo(server.getCopyTaskTlsPort());
                    });
                    var planner = new StageImportPreparationDispatcher(db.role.publication(), workers,
                            transport, db.meta::epoch, java.util.Optional.empty(), journal);
                    String previous = null;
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
                        var recovery = new StageImportPreparationDispatcher(db.role.publication(), workers,
                                interruptedTransport, db.meta::epoch, java.util.Optional.empty(), journal);
                        assertThatThrownBy(() -> recovery.prepareExact(opened.manifest(), source, USER, opened.owner()))
                                .hasMessageContaining("fixture stops before original Worker send");
                        var outstanding = journal.open(manifest, USER, opened.owner());
                        assertThat(outstanding).hasSize(1);
                        previous = outstanding.get(0).taskId();
                        assertThat(journal.issued).containsExactly(previous);
                        assertThat(journal.predecessor(manifest, outstanding.get(0), USER, opened.owner())
                                .attempt()).isEqualTo(outstanding.get(0));
                        recovery.recoverPredecessors(opened.manifest(), USER, opened.owner());
                        assertThat(drain.get()).isNotNull();
                        assertThat(drain.get().isSuccess()).isTrue();
                        assertThat(drain.get().executionDrainReceipt().getExecutionDrainState()).isEqualTo(
                                org.pangrova.protocol.v2.ExecutionDrainState
                                        .EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
                        assertThat(journal.open(manifest, USER, opened.owner())).isEmpty();
                        assertThat(http.requestCount()).isEqualTo(before);
                    }
                    var selected = planner.prepareExact(opened.manifest(), source, USER, opened.owner());
                    assertThat(selected.object()).isEqualTo(content);
                    assertThat(selected.revision().scopeSha256()).isEqualTo(capability.backendSha256());
                    assertThat(journal.open(manifest, USER, opened.owner())).isEmpty();
                    var request = control.attempt.get().request();
                    var task = request.attempt().taskId();
                    assertThat(task).isNotEqualTo(previous);
                    assertThat(journal.issued).containsExactlyElementsOf(recoverPredecessor
                            ? List.of(previous, task) : List.of(task));
                    var evidence = db.meta.exactEvidence(db.destination, request, opened.owner());
                    assertThat(evidence.result()).isNotEmpty();
                    assertThat(evidence.candidate()).isEqualTo(selected.revision());
                    assertThat(evidence.winner().publicationId()).isEqualTo(selected.publicationId());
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
        StagePreparationCapability register(InMemoryWorkerRegistry registry) {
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

    /** Count a reservation only after reading the exact issue back through its current fenced owner. */
    private static final class ObservedIssuance implements PreparationJournal {
        private final PreparationJournal original;
        private final List<String> issued = new java.util.ArrayList<>();

        private ObservedIssuance(PreparationJournal original) {
            this.original = original;
        }

        @Override
        public StageImportAccess.Ticket reserve(StageImportManifest manifest, StageImportManifest.Source source,
                StageImportAccess.Attempt attempt, TaskStateEvent event, int copyTlsPort,
                UserIdentity actor, ExecutionAnchor anchor) {
            var ticket = original.reserve(manifest, source, attempt, event, copyTlsPort, actor, anchor);
            var stored = predecessor(manifest, attempt, actor, anchor);
            assertThat(stored.attempt()).isEqualTo(attempt);
            assertThat(stored.attempt().taskId()).isEqualTo(event.taskId());
            issued.add(event.taskId());
            return ticket;
        }

        @Override
        public StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor, ExecutionAnchor anchor) {
            return original.confirmed(state, actor, anchor);
        }

        @Override
        public List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
                List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor) {
            return original.confirmedExact(manifest, copies, actor, anchor);
        }

        @Override
        public List<StageImportAccess.Attempt> open(StageImportManifest manifest, UserIdentity actor,
                ExecutionAnchor anchor) {
            return original.open(manifest, actor, anchor);
        }

        @Override
        public void joined(StageImportAccess.Request request, byte[] result, boolean success,
                UserIdentity actor, ExecutionAnchor anchor) {
            original.joined(request, result, success, actor, anchor);
        }

        @Override
        public void drained(StageImportManifest manifest, StageImportAccess.Attempt attempt, byte[] receipt,
                UserIdentity actor, ExecutionAnchor anchor) {
            original.drained(manifest, attempt, receipt, actor, anchor);
        }

        @Override
        public StageImportAccess.PredecessorIssuance predecessor(StageImportManifest manifest,
                StageImportAccess.Attempt attempt, UserIdentity actor, ExecutionAnchor anchor) {
            return original.predecessor(manifest, attempt, actor, anchor);
        }
    }

    /** The existing authorized source projection fixture observes the actual scheduler's newly issued request. */
    private record IssuedTransport(RemoteTaskDispatcher actual, CoordinatorFixture control,
                                   MetaExactIssuer db, MetaExactIssuer.Opened opened,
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
            if (!control.attempt.compareAndSet(null, new MetaExactIssuer.Attempt(db, db.role.jobs(),
                    db.role.publication(), opened.manifest(), opened.owner(), admitted, receipt))) {
                throw new AssertionError("Duplicate Stage send");
            }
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
        private final AtomicReference<MetaExactIssuer.Attempt> attempt = new AtomicReference<>();
        private final AtomicReference<StageImportSourceHttp.Request> wire = new AtomicReference<>();
        private final Server server;

        CoordinatorFixture(MetaExactIssuer db, ObjectLocation incoming) throws Exception {
            var resources = new ResourceConfig();
            resources.register(new AuthenticationFilter(auth, secret));
            var anchors = db.meta.anchors();
            resources.register(new StageExactPublicationResource(db.role.publication(), execution -> anchors.current(execution)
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
