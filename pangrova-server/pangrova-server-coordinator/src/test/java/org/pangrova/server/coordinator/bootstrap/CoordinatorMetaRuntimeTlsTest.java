package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselinePage;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationResponse;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ListWorkersResponse;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineResponse;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipRequest;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipResponse;
import org.pangrova.protocol.meta.v1.ResolvedScopeRoute;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerListPage;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual local mTLS Coordinator Meta membership and Worker discovery fixture, not Rust authority evidence. */
final class CoordinatorMetaRuntimeTlsTest {
    private static final String COORDINATOR_ID = "coordinator-meta-test";
    private static final String INCARNATION = "incarnation-meta-test";
    private static final byte[] CLUSTER = new byte[]{1, 2};
    private static final byte[] GROUP = new byte[]{3, 4};
    private static final WorkerShuffleDeployment NATIVE = new WorkerShuffleDeployment("NATIVE", null);
    private static final CoordinatorMetaRuntime.Tuning TUNING = new CoordinatorMetaRuntime.Tuning(
            Duration.ofSeconds(5), Duration.ofMillis(200), Duration.ofMillis(100),
            Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(1),
            new CoordinatorCatalogBaselineClient.Limits(128, 1_048_576, 1024, 16L * 1024 * 1024));

    @TempDir Path temporary;

    @Test
    void registersRenewsPublishesWorkersDrainsAndRetires() throws Exception {
        try (var fixture = new Fixture()) {
            WorkerManager manager = new WorkerManager(20_000, 60_000, fixture.runtime.workerRegistry(), NATIVE);
            var active = new AtomicInteger();
            manager.addTopologyListener(workers -> active.set(workers.size()));
            fixture.runtime.attachWorkerManager(manager);
            fixture.runtime.start(18080);

            assertThat(fixture.runtime.readyLeaseLive()).isTrue();
            assertThat(fixture.runtime.workerRegistry().activeWorkerInfos()).hasSize(1);
            assertThat(manager.getActiveWorkers()).hasSize(1);
            WorkerInfo worker = manager.getActiveWorkers().get(0);
            assertThat(worker.workerId()).isEqualTo("worker-a");
            assertThat(worker.host()).isEqualTo("worker.example");
            assertThat(worker.httpPort()).isEqualTo(8090);
            assertThat(worker.workerExecutionIdentity())
                    .isEqualTo(new WorkerExecutionIdentity(
                            "00000000-0000-0000-0000-000000000001",
                            "00000000-0000-0000-0000-000000000002"));
            assertThat(worker.capabilityInventory().getProtocol().getMajor()).isEqualTo(2);
            assertThat(active).hasValue(1);
            assertThat(fixture.coordinator.events).containsExactly("register", "markReady");
            assertThat(fixture.coordinator.baselines).hasValue(1);

            await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    assertThat(fixture.coordinator.renews.get()).isPositive());

            fixture.runtime.beginDrain();
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.runtime.registeredLeaseLive()).isTrue();
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING);

            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
        }
    }

    @Test
    void unavailableWorkerViewFailsClosedAndRecoversOnlyFromFreshMetaView() throws Exception {
        try (var fixture = new Fixture()) {
            WorkerManager manager = new WorkerManager(20_000, 60_000, fixture.runtime.workerRegistry(), NATIVE);
            fixture.runtime.attachWorkerManager(manager);
            fixture.runtime.start(18080);
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                    assertThat(manager.getActiveWorkers()).hasSize(1));

            fixture.workers.unavailable = true;
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                    assertThat(manager.getActiveWorkers()).isEmpty());
            await().atMost(Duration.ofSeconds(1)).untilAsserted(() ->
                    assertThat(fixture.runtime.readyLeaseLive()).isTrue());

            fixture.workers.unavailable = false;
            fixture.workers.includeWorker = false;
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                    assertThat(manager.getActiveWorkers()).isEmpty());
            fixture.workers.includeWorker = true;
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                    assertThat(manager.getActiveWorkers()).hasSize(1));
        }
    }

    @Test
    void metaTaskSelectionEmitterDerivesExactSealAndFailsClosedWithoutRegistrar() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var fence = fixture.runtime.currentProcessFence();
            var worker = workerInfo("00000000-0000-0000-0000-000000000001",
                    "00000000-0000-0000-0000-000000000002");
            var request = taskRequest(fixture.runtime.executionAuthorityEpoch(), fence, worker);
            var expected = CanonicalTaskAdmissionSeals.create(request.taskRequest());
            var calls = new AtomicInteger();
            var emitted = new org.pangrova.protocol.v2.TaskAdmissionSealRequest[1];
            var emitter = new CoordinatorMetaTaskSelectionEmitter(() -> fixture.runtime,
                    (runtime, exact, seal, selectedWorker) -> {
                        assertThat(runtime).isSameAs(fixture.runtime);
                        assertThat(exact).isEqualTo(request);
                        assertThat(selectedWorker).isEqualTo(worker);
                        emitted[0] = seal;
                        calls.incrementAndGet();
                    });
            emitter.emit(request, worker);
            assertThat(calls).hasValue(1);
            assertThat(emitted[0]).isEqualTo(expected);
            assertThat(emitted[0].getCanonicalRequestChecksum().getDigest())
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest())
                            .getCanonicalRequestChecksum().getDigest());

            var failed = new CoordinatorMetaTaskSelectionEmitter(() -> fixture.runtime, null);
            assertThatThrownBy(() -> failed.emit(request, worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("externally provisioned original SourceAuthority task records");

            var wrongEpoch = taskRequest(fixture.runtime.executionAuthorityEpoch() + 1, fence, worker);
            assertThatThrownBy(() -> emitter.emit(wrongEpoch, worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("control epoch");
            assertThat(calls).hasValue(1);
        }
    }

    private static WorkerInfo workerInfo(String admissionDomain, String incarnation) {
        var identity = new WorkerExecutionIdentity(admissionDomain, incarnation);
        return new WorkerInfo("worker-meta", "127.0.0.1", 8090, 0, 0,
                org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                0.1, 0, 4L * 1024 * 1024 * 1024, Instant.now(), 0.9, null, 2, null, List.of(), null,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory(), 0, identity);
    }

    private static SubmitTaskRequest taskRequest(long controlEpoch,
            CoordinatorProcessFence fence, WorkerInfo worker) {
        var session = new QuerySession("query-meta-task", java.util.Map.of(),
                new UserIdentity("test-user", java.util.Set.of(), java.util.Map.of(), Instant.now()),
                "tenant-1", java.util.Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(), java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty());
        var grant = StageResourceGrant.newBuilder().setGrantId("meta-task-grant")
                .setNativeMemoryBytes(1024L).setCpuSlots(4).build();
        var binding = org.pangrova.protocol.v2.WriteOutputBinding.newBuilder()
                .setConnector(org.pangrova.protocol.v2.ConnectorWriteBinding.newBuilder()).build();
        var write = new WriteConfig("catalog.schema.table", "APPEND", List.of(), null, 0L,
                java.util.Base64.getEncoder().encodeToString(binding.toByteArray()));
        var raw = TaskRequestFactory.buildDmlWriteRequest(new TaskRequestFactory.DmlWriteTask(
                session, new TaskRequestFactory.FrozenStagePlan(new byte[]{1, 2, 3}), grant,
                List.of(), List.of(), List.of(), write, 30, TaskAttemptDescriptor.of(1, 0))).taskRequest();
        var attempt = raw.getAttempt().toBuilder()
                .setControlEpoch(controlEpoch)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(fence.getIdentity().getCoordinatorId())
                        .setOwnerIncarnation(fence.getIdentity().getIncarnation())
                        .setFencingToken(1))
                .setWorkerExecutionIdentity(worker.workerExecutionIdentity().toProto())
                .build();
        return SubmitTaskRequest.from(raw.toBuilder().setAttempt(attempt).build());
    }

    @Test
    void configuredCatalogBaselineInstallerClosesBeforeReadyAndFailureFailClosed() throws Exception {
        try (var fixture = new Fixture()) {
            var installed = new AtomicInteger();
            fixture.runtime.configureCatalogBaselineInstaller((baseline, maximum) -> {
                assertThat(baseline.records()).isEmpty();
                assertThat(maximum).isEqualTo(1024);
                assertThat(fixture.coordinator.events).containsExactly("register");
                baseline.requireLive();
                installed.incrementAndGet();
            });
            fixture.runtime.start(18080);
            assertThat(installed).hasValue(1);
            assertThat(fixture.coordinator.events).containsExactly("register", "markReady");
        }
        try (var fixture = new Fixture()) {
            fixture.runtime.configureCatalogBaselineInstaller((baseline, maximum) -> {
                throw new IllegalStateException("baseline installation refused");
            });
            assertThatThrownBy(() -> fixture.runtime.start(18080))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("baseline installation refused");
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.events).containsExactly("register");
        }
    }

    @Test
    void catalogBaselineFailureRollsBackRegisteredMembership() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.coordinator.failBaseline = true;
            assertThatThrownBy(() -> fixture.runtime.start(18080))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.events).containsExactly("register");
            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "beginDrain", "retire");
        }
    }

    @Test
    void metaRegistrationFailureFailsStartupWithoutStartingLegacyPath() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.coordinator.failRegister = true;
            assertThatThrownBy(() -> fixture.runtime.start(18080))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.events).containsExactly("register");
        }
    }

    @Test
    void nonRootConfiguredScopeIsRejectedBeforeOpeningMetaEndpoint() throws Exception {
        try (var fixture = new Fixture()) {
            var invalid = new MetaDeploymentSettings("localhost", fixture.port, CLUSTER, GROUP,
                    "system/not-root/v1".getBytes(StandardCharsets.US_ASCII), 1, 1, 1,
                    fixture.settings.rootCa(), fixture.settings.certificateChain(),
                    fixture.settings.privateKey(), fixture.settings.peerCertificateSha256());
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(invalid, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("exact selected initial root route");
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final TestTlsAuthority.Identity serverIdentity;
        final TestTlsAuthority.Identity clientIdentity;
        final ByteString clientLeaf;
        final RootService root = new RootService();
        final CoordinatorService coordinator;
        final WorkerService workers = new WorkerService();
        final Server server;
        final int port;
        final MetaDeploymentSettings settings;
        final CoordinatorMetaRuntime runtime;

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            serverIdentity = authority.issue("meta", "localhost", false);
            clientIdentity = authority.issue("coordinator", "localhost", false);
            clientLeaf = ByteString.copyFrom(HexFormat.of().parseHex(
                    fingerprint(clientIdentity.certificateChain())));
            coordinator = new CoordinatorService(clientLeaf);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(root).addService(coordinator).addService(workers)
                    .build().start();
            port = server.getPort();
            settings = new MetaDeploymentSettings("localhost", port, CLUSTER, GROUP,
                    "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII), 1, 1, 1,
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain()));
            runtime = new CoordinatorMetaRuntime(settings, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING);
        }

        @Override
        public void close() throws Exception {
            runtime.close();
            server.shutdownNow().awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static final class RootService extends RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        @Override
        public void resolveScopeRoute(ResolveScopeRouteRequest request,
                StreamObserver<ResolveScopeRouteResponse> out) {
            String scope = request.getScopeId().toStringUtf8();
            if (!scope.equals("system/coordinator-registry/v1") && !scope.equals("system/worker-registry/v1")
                    && !scope.equals("system/security-source-publication/v1")
                    && !scope.equals("system/execution-owner/v1")) {
                out.onNext(ResolveScopeRouteResponse.newBuilder().setUnavailable(
                        WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            ReadRoute route = request.getRootRoute().toBuilder().setScopeId(request.getScopeId()).build();
            out.onNext(ResolveScopeRouteResponse.newBuilder().setRoute(ResolvedScopeRoute.newBuilder()
                    .setRoute(route).setRootApplied(log(3)).setGroupMembership(log(3))
                    .setObservedAt(at(Instant.now().minusMillis(10)))
                    .setExpiresAt(request.getAbsoluteDeadline())).build());
            out.onCompleted();
        }
    }

    private static final class CoordinatorService
            extends CoordinatorMembershipServiceGrpc.CoordinatorMembershipServiceImplBase {
        final ByteString leaf;
        final List<String> events = new ArrayList<>();
        final AtomicInteger baselines = new AtomicInteger();
        final AtomicInteger renews = new AtomicInteger();
        volatile boolean failRegister;
        volatile boolean failBaseline;
        volatile CoordinatorMembershipReceipt current;

        CoordinatorService(ByteString leaf) {
            this.leaf = leaf;
        }

        @Override
        public synchronized void readCoordinatorEnrollment(ReadCoordinatorEnrollmentRequest request,
                StreamObserver<ReadCoordinatorEnrollmentResponse> out) {
            var enrollment = CurrentCoordinatorEnrollment.newBuilder().setRoute(request.getRoute())
                    .setIdentity(CoordinatorProcessIdentity.newBuilder()
                            .setCoordinatorId(COORDINATOR_ID).setIncarnation(INCARNATION))
                    .setCertificateSha256(leaf).setEnrollmentRevision(1).setRootApplied(log(3))
                    .setObservedAt(at(Instant.now().minusMillis(10))).build();
            out.onNext(ReadCoordinatorEnrollmentResponse.newBuilder().setEnrollment(enrollment).build());
            out.onCompleted();
        }

        @Override
        public synchronized void mutateCoordinatorMembership(CoordinatorMembershipMutationRequest request,
                StreamObserver<CoordinatorMembershipMutationResponse> out) {
            CoordinatorMembershipMutationResponse.Builder response = CoordinatorMembershipMutationResponse.newBuilder();
            switch (request.getActionCase()) {
                case REGISTER -> {
                    events.add("register");
                    if (failRegister) {
                        response.setRejected(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.Rejection
                                        .PERMISSION_DENIED));
                        break;
                    }
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                            request.getRegister().getRegistration().getIdentity(),
                            registrationSha256(request.getRegister().getRegistration()),
                            1L, request.getRegister().getLeaseMillis());
                    response.setReceipt(current);
                }
                case MARK_READY -> {
                    events.add("markReady");
                    var expected = request.getMarkReady().getExpected();
                    var baseline = request.getMarkReady().getBaseline();
                    if (!expected.equals(current.getFence())
                            || !baseline.getRegistrationSha256().equals(current.getRegistrationSha256())) {
                        response.setRejected(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.Rejection
                                        .FENCED));
                        break;
                    }
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                            expected.getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    response.setReceipt(current);
                }
                case RENEW -> {
                    renews.incrementAndGet();
                    var expected = request.getRenew().getExpected();
                    if (current == null || !expected.equals(current.getFence())) {
                        response.setRejected(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.Rejection
                                        .FENCED));
                        break;
                    }
                    current = receipt(request, current.getLifecycle(), expected.getIdentity(),
                            current.getRegistrationSha256(), current.getRegistrationRevision(),
                            request.getRenew().getLeaseMillis());
                    response.setReceipt(current);
                }
                case BEGIN_DRAIN -> {
                    events.add("beginDrain");
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING,
                            request.getBeginDrain().getExpected().getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    response.setReceipt(current);
                }
                case RETIRE -> {
                    events.add("retire");
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED,
                            request.getRetire().getExpected().getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    response.setReceipt(current);
                }
                default -> throw io.grpc.Status.INVALID_ARGUMENT.asRuntimeException();
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public synchronized void resolveCoordinatorMembership(ResolveCoordinatorMembershipRequest request,
                StreamObserver<ResolveCoordinatorMembershipResponse> out) {
            if (current == null || !current.getOperationId().equals(request.getOriginal().getOperationId())) {
                out.onNext(ResolveCoordinatorMembershipResponse.newBuilder().setUnavailable(
                        WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM)).build());
            } else {
                out.onNext(ResolveCoordinatorMembershipResponse.newBuilder().setReceipt(current).build());
            }
            out.onCompleted();
        }

        @Override
        public synchronized void readCoordinatorCatalogBaseline(ReadCoordinatorCatalogBaselineRequest request,
                StreamObserver<ReadCoordinatorCatalogBaselineResponse> out) {
            baselines.incrementAndGet();
            if (failBaseline || current == null) {
                out.onNext(ReadCoordinatorCatalogBaselineResponse.newBuilder().setUnavailable(
                        WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM)).build());
                out.onCompleted();
                return;
            }
            var catalogRoute = request.getRegistryRoute().toBuilder()
                    .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1")).build();
            var cut = WorkerReadCut.newBuilder().setRoute(catalogRoute).setGeneration(1)
                    .setActivationVersion(1).setApplied(log(3))
                    .setObservedAt(at(Instant.now().minusMillis(10)))
                    .setExpiresAt(request.getAbsoluteDeadline()).build();
            var baseline = CoordinatorCatalogBaseline.newBuilder().setCatalogRoute(catalogRoute)
                    .setApplied(log(3)).setGeneration(1).setActivationVersion(1)
                    .setRegistrationRevision(current.getRegistrationRevision())
                    .setRegistrationSha256(current.getRegistrationSha256()).setCatalogCount(0)
                    .setCatalogRosterSha256(emptyDigest("PANGROVA-META-CURRENT-CATALOG-ROSTER-V1\0", 8)).build();
            out.onNext(ReadCoordinatorCatalogBaselineResponse.newBuilder().setPage(
                    CoordinatorCatalogBaselinePage.newBuilder().setCut(cut).setComplete(
                            CoordinatorCatalogBaselineComplete.newBuilder().setBaseline(baseline)
                                    .setCompletedSeal(ByteString.copyFrom(new byte[65])))).build());
            out.onCompleted();
        }

        private CoordinatorMembershipReceipt receipt(CoordinatorMembershipMutationRequest request,
                CoordinatorMemberLifecycle lifecycle, CoordinatorProcessIdentity identity,
                ByteString registrationSha, long registrationRevision, long leaseMillis) {
            long nextRevision = current == null ? 1 : current.getAppliedRevision() + 1;
            long nextVersion = current == null ? 1 : current.getMemberVersion() + 1;
            Instant expiry = lifecycle == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                    || request.hasRenew()
                    ? Instant.now().plusMillis(leaseMillis).truncatedTo(ChronoUnit.MICROS)
                    : current.getExpiresAt() == null ? Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS)
                            : Instant.ofEpochSecond(current.getExpiresAt().getEpochSecond(),
                                    current.getExpiresAt().getNano());
            return CoordinatorMembershipReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(nextRevision).setFence(CoordinatorProcessFence.newBuilder()
                            .setIdentity(identity).setGeneration(1).setToken(1))
                    .setLifecycle(lifecycle).setRegistrationSha256(registrationSha)
                    .setRegistrationRevision(registrationRevision).setMemberVersion(nextVersion)
                    .setExpiresAt(at(expiry)).build();
        }
    }

    private static final class WorkerService extends WorkerRegistryServiceGrpc.WorkerRegistryServiceImplBase {
        volatile boolean unavailable;
        volatile boolean includeWorker = true;

        @Override
        public void listWorkers(ListWorkersRequest request, StreamObserver<ListWorkersResponse> out) {
            if (unavailable) {
                out.onNext(ListWorkersResponse.newBuilder().setUnavailable(
                        WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM)).build());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now();
            var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                    .setActivationVersion(1).setApplied(log(5))
                    .setObservedAt(at(now.minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline()).build();
            var page = WorkerListPage.newBuilder().setCut(cut);
            if (includeWorker) {
                page.addMembers(member(now));
            }
            page.setCompleteWatchCursor(WorkerWatchCursor.newBuilder().setRoute(request.getRoute())
                    .setGeneration(1).setActivationVersion(1).setApplied(log(5))
                    .setSealedToken(ByteString.copyFromUtf8("fixture-seal")).build());
            out.onNext(ListWorkersResponse.newBuilder().setPage(page).build());
            out.onCompleted();
        }

        private static WorkerMemberObservation member(Instant now) {
            WorkerRegistration registration = WorkerRegistration.newBuilder()
                    .setIdentity(WorkerProcessIdentity.newBuilder().setWorkerId("worker-a")
                            .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                            .setIncarnationId("00000000-0000-0000-0000-000000000002"))
                    .setHost("worker.example").setHttpPort(8090).setTransportPort(8091)
                    .setResultPort(0).setCopyTlsPort(0).setProtocolVersion(2)
                    .setCdcIngestSupported(false)
                    .setCapabilityInventory(ActualNativeCatalogue.inventory().toByteString())
                    .setShuffle(org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.newBuilder()
                            .setMode(org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.Mode.NATIVE))
                    .build();
            WorkerProcessFence fence = WorkerProcessFence.newBuilder()
                    .setIdentity(registration.getIdentity()).setGeneration(1).setFencingToken(1).build();
            AnchorInstant registeredAt = at(now.minusMillis(20));
            ByteString digest = staticRecordDigest(fence, 5, registeredAt, registration);
            WorkerLease lease = WorkerLease.newBuilder().setFence(fence).setRevision(5)
                    .setRegistrationRevision(5).setRegistrationRecordSha256(digest)
                    .setLifecycle(WorkerLifecycle.WORKER_READY)
                    .setCommittedExpiresAt(at(now.plusSeconds(30).truncatedTo(ChronoUnit.MICROS))).build();
            return WorkerMemberObservation.newBuilder().setRegistration(registration).setLease(lease)
                    .setRegisteredAt(registeredAt).setTransportFenced(false).build();
        }
    }

    private static AnchorInstant at(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }

    private static ByteString emptyDigest(String domain, int countBytes) {
        var digest = Sha256Digests.sha256();
        digest.update(domain.getBytes(StandardCharsets.US_ASCII));
        digest.update(new byte[countBytes]);
        return ByteString.copyFrom(digest.digest());
    }

    private static ByteString registrationSha256(CoordinatorRegistration registration) {
        try {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                out.write("PANGROVA-META-COORDINATOR-REGISTRATION-V1\0".getBytes(StandardCharsets.US_ASCII));
                frame(out, registration.getIdentity().getCoordinatorId().getBytes(StandardCharsets.UTF_8));
                frame(out, registration.getIdentity().getIncarnation().getBytes(StandardCharsets.UTF_8));
                frame(out, registration.getHost().getBytes(StandardCharsets.UTF_8));
                out.writeShort(registration.getHttpPort());
                out.writeByte(registration.hasCapabilities() ? 1 : 0);
                if (registration.hasCapabilities()) {
                    frame(out, registration.getCapabilities().getBytes(StandardCharsets.UTF_8));
                }
            }
            return ByteString.copyFrom(Sha256Digests.sha256().digest(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static ByteString staticRecordDigest(WorkerProcessFence fence, long revision,
            AnchorInstant registeredAt, WorkerRegistration registration) {
        try {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                writeWorkerFence(out, fence);
                out.writeLong(revision);
                out.writeLong(registeredAt.getEpochSecond());
                out.writeInt(registeredAt.getNano());
                writeRegistration(out, registration);
                out.writeBoolean(false);
            }
            return ByteString.copyFrom(Sha256Digests.sha256().digest(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static void writeWorkerFence(DataOutputStream out, WorkerProcessFence fence) throws IOException {
        frame(out, fence.getIdentity().getWorkerId().getBytes(StandardCharsets.UTF_8));
        frame(out, fence.getIdentity().getAdmissionDomainId().getBytes(StandardCharsets.UTF_8));
        frame(out, fence.getIdentity().getIncarnationId().getBytes(StandardCharsets.UTF_8));
        out.writeLong(fence.getGeneration());
        out.writeLong(fence.getFencingToken());
    }

    private static void writeRegistration(DataOutputStream out, WorkerRegistration r) throws IOException {
        frame(out, r.getIdentity().getWorkerId().getBytes(StandardCharsets.UTF_8));
        frame(out, r.getIdentity().getAdmissionDomainId().getBytes(StandardCharsets.UTF_8));
        frame(out, r.getIdentity().getIncarnationId().getBytes(StandardCharsets.UTF_8));
        frame(out, r.getHost().getBytes(StandardCharsets.UTF_8));
        out.writeShort(r.getHttpPort());
        out.writeShort(r.getTransportPort());
        out.writeShort(r.getProtocolVersion());
        out.writeBoolean(r.hasRackId());
        if (r.hasRackId()) longText(out, r.getRackId());
        out.writeInt(r.getDataLocalityCount());
        for (String locality : r.getDataLocalityList()) longText(out, locality);
        out.writeShort(r.getResultPort());
        out.writeShort(r.getCopyTlsPort());
        out.writeByte(r.hasShuffle() ? r.getShuffle().getModeValue() : 0);
        if (r.hasShuffle() && r.getShuffle().hasProvider()) {
            frame(out, r.getShuffle().getProvider().getBytes(StandardCharsets.UTF_8));
        }
        out.writeBoolean(r.getCdcIngestSupported());
        out.writeByte(r.hasStage() ? r.getStage().getModeValue() : 0);
        if (r.hasStage()) {
            r.getStage().getBackendScopeSha256().writeTo(out);
            out.writeLong(r.getStage().getMaxSourceBytes());
            out.writeShort(r.getStage().getAllowedMimeTypesCount());
            for (String mime : r.getStage().getAllowedMimeTypesList()) {
                frame(out, mime.getBytes(StandardCharsets.UTF_8));
            }
        }
        out.writeInt(r.getCapabilityInventory().size());
        r.getCapabilityInventory().writeTo(out);
    }

    private static void longText(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void frame(DataOutputStream out, byte[] value) throws IOException {
        out.writeShort(value.length);
        out.write(value);
    }

    private static String fingerprint(Path cert) {
        try (var in = Files.newInputStream(cert)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                    .generateCertificate(in).getEncoded());
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot fingerprint test certificate", failure);
        }
    }
}
