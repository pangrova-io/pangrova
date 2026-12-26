package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.RegisterOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.SourceCatalogAclCatalog;
import org.pangrova.protocol.meta.v1.SourceCatalogAclGrant;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceCatalogAclRole;
import org.pangrova.protocol.meta.v1.SourceMetadataPrivilege;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceTaskProgressOutcome;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient;
import org.pangrova.metastore.client.MetaCallDeadline;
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
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentJournalProviderActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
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
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.WorkerMemoryPressure;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetryAbsent;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetryObservation;
import org.pangrova.protocol.meta.v1.WorkerTenantUsage;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import javax.net.ssl.SSLSession;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.Certificate;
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
            Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(5),
            new CoordinatorCatalogBaselineClient.Limits(128, 1_048_576, 1024, 16L * 1024 * 1024));
    private static final Context.Key<String> CLIENT_LEAF = Context.key("runtime-test-client-leaf");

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
            // Absence of Meta soft telemetry keeps the fail-closed empty sample.
            assertThat(worker.memoryPressure()).isEqualTo(org.pangrova.common.enums.MemoryPressure.NONE);
            assertThat(worker.availableMemoryBytes()).isZero();
            assertThat(worker.cacheSummary()).isNull();
            assertThat(active).hasValue(1);
            // A bounded Coordinator Meta read populates WorkerInfo without a local sample.
            fixture.workers.softSample = WorkerSoftTelemetry.newBuilder()
                    .setMemoryPressure(WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_HIGH)
                    .setCpuUtilization(0.4).setInFlightTaskCount(3).setAvailableMemoryBytes(123456)
                    .addCachedFilePaths("/data/warm.parquet")
                    .addTenantUsage(WorkerTenantUsage.newBuilder().setTenantId("tenant-a")
                            .setMemoryBytes(4096).setActiveQueries(2))
                    .setSampleSequence(1).build();
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
                assertThat(fixture.runtime.workerRegistry().activeWorkerInfos()).isNotEmpty();
                WorkerInfo current = fixture.runtime.workerRegistry().activeWorkerInfos().get(0);
                assertThat(current.memoryPressure())
                        .isEqualTo(org.pangrova.common.enums.MemoryPressure.HIGH);
                assertThat(current.cpuUtilization()).isEqualTo(0.4);
                assertThat(current.inFlightTaskCount()).isEqualTo(3);
                assertThat(current.availableMemoryBytes()).isEqualTo(123456);
                assertThat(current.cacheSummary().cachedFilePaths()).containsExactly("/data/warm.parquet");
            });
            fixture.workers.softSample = null;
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

    @Test
    void productionRegistrarRegistersOriginalSourceTaskAndDuplicateIsIdempotent() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var harness = OriginalTaskHarness.create(fixture.runtime);
            var emitter = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            emitter.emit(harness.request, harness.worker);
            assertThat(fixture.sourceAuthority.registrations).hasValue(1);
            var first = fixture.sourceAuthority.last;
            assertThat(first).isNotNull();
            assertThat(first.getExecutionId()).isEqualTo(harness.executionId);
            assertThat(first.getTaskId()).isEqualTo(harness.taskId);
            assertThat(first.getWorkerId()).isEqualTo("worker-a");
            assertThat(first.getTaskRequest().size()).isPositive();
            assertThat(first.getAdmissionSeal().size()).isPositive();
            assertThat(first.getOriginalWriteBinding().size()).isPositive();
            assertThat(first.getAuthorizationReceiptSha256().size()).isEqualTo(32);
            assertThat(first.getWriteBindingFrame().getProvider()).isEqualTo(1);
            assertThat(first.getRequestFrame().getProvider()).isEqualTo(1);
            assertThat(first.getWriteBindingFrame().getVersionId()).isEqualTo("source-frame-version-1");
            assertThat(first.getRequestFrame().getVersionId()).isEqualTo("source-frame-version-2");
            assertThat(first.getWriteBindingFrame().getSizeBytes()).isEqualTo(first.getOriginalWriteBinding().size());
            assertThat(first.getRequestFrame().getSizeBytes()).isEqualTo(first.getTaskRequest().size());
            assertThat(first.getWriteBindingFrame().getContentSha256()).isEqualTo(ByteString.copyFrom(
                    Sha256Digests.sha256().digest(first.getOriginalWriteBinding().toByteArray())));
            assertThat(first.getRequestFrame().getContentSha256()).isEqualTo(ByteString.copyFrom(
                    Sha256Digests.sha256().digest(first.getTaskRequest().toByteArray())));
            assertThat(first.getPartitionsList()).containsExactly(
                    org.pangrova.protocol.meta.v1.OriginalTaskPartition.newBuilder()
                            .setStage(0).setPartition(0).build());
            assertThat(harness.accessor.puts).hasValue(2);
            assertThat(harness.accessor.verifiedHeads).hasValue(2);

            emitter.emit(harness.request, harness.worker);
            assertThat(fixture.sourceAuthority.registrations).hasValue(2);
            assertThat(fixture.sourceAuthority.last).isEqualTo(first);
            assertThat(harness.accessor.puts).hasValue(2);
            assertThat(harness.accessor.reusedHeads).hasValue(2);
        }
    }

    @Test
    void productionRegistrarFailsClosedOnMismatchUnavailableDeniedAndMissingRoute() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var harness = OriginalTaskHarness.create(fixture.runtime);
            var emitter = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            var foreignWorker = new WorkerInfo("worker-a", "worker.example", 8090, 8091, 0,
                    org.pangrova.scheduler.api.enums.HealthState.ACTIVE,
                    org.pangrova.common.enums.MemoryPressure.NONE, 0.1, 0, 4L * 1024 * 1024 * 1024,
                    Instant.now(), 0.9, null, 2, null, List.of(), null,
                    org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory(), 0,
                    new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                            "00000000-0000-0000-0000-000000000009"));
            assertThatThrownBy(() -> emitter.emit(harness.request, foreignWorker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Worker differs");
            var staleEpoch = harness.withAttempt(attempt -> attempt
                    .setControlEpoch(harness.request.taskRequest().getAttempt().getControlEpoch() + 1));
            assertThatThrownBy(() -> emitter.emit(staleEpoch, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("control epoch");
            var staleFence = harness.withAttempt(attempt -> attempt
                    .setExecutionOwner(attempt.getExecutionOwner().toBuilder().setFencingToken(0)));
            assertThatThrownBy(() -> emitter.emit(staleFence, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not canonical");
            var wrongOwner = harness.withAttempt(attempt -> attempt
                    .setExecutionOwner(attempt.getExecutionOwner().toBuilder().setOwnerIncarnation("foreign")));
            assertThatThrownBy(() -> emitter.emit(wrongOwner, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("execution owner");
            var tooWide = OriginalTaskHarness.worker(Character.toString(0x1f680).repeat(32) + "x");
            assertThatThrownBy(() -> emitter.emit(harness.request, tooWide))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("registration inputs");
            assertThat(harness.accessor.puts).hasValue(0);
            assertThat(harness.accessor.verifiedHeads).hasValue(0);
            assertThat(fixture.sourceAuthority.registrations).hasValue(0);

            fixture.sourceAuthority.denied = true;
            assertThatThrownBy(() -> emitter.emit(harness.request, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("denied or unavailable");
            fixture.sourceAuthority.denied = false;
            fixture.sourceAuthority.unavailable = true;
            assertThatThrownBy(() -> emitter.emit(harness.request, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("denied or unavailable");
            fixture.sourceAuthority.unavailable = false;
            assertThat(fixture.sourceAuthority.registrations).hasValue(2);

            var missingRoute = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    null, null, harness.tasks, harness.writes);
            assertThatThrownBy(() -> missingRoute.emit(harness.request, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("meta.source-frame-provider.storage.*");
        }
    }

    @Test
    void bootstrapMetaSourceFrameProviderValidatesExplicitRouteAndAccessorIdentity() throws Exception {
        try (var fixture = new Fixture()) {
            var bootstrap = new CoordinatorBootstrap(
                    CoordinatorBootstrapConfig.withDefaults("meta-source-frame-bootstrap", 0));
            var provider = OriginalTaskHarness.frameProvider();
            assertThatThrownBy(() -> bootstrap.configureMetaSourceFrameProvider(
                    OriginalTaskHarness.location(), provider))
                    .isInstanceOf(IllegalStateException.class);
            bootstrap.configureMetaDeployment(fixture.settings);
            assertThatThrownBy(() -> bootstrap.configureMetaSourceFrameProvider(
                    OriginalTaskHarness.location(), OriginalTaskHarness.foreignProvider()))
                    .isInstanceOf(IllegalArgumentException.class);
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), provider);
            assertThatThrownBy(() -> bootstrap.configureMetaSourceFrameProvider(
                    OriginalTaskHarness.location(), provider))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void productionRegistrarRejects257PartitionsBeforeUploadingEitherFrame() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var harness = new OriginalTaskHarness(fixture.runtime, 257);
            var emitter = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            assertThatThrownBy(() -> emitter.emit(harness.request, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("registration inputs")
                    .cause().isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("partition roster");
            assertThat(harness.accessor.puts).hasValue(0);
            assertThat(harness.accessor.verifiedHeads).hasValue(0);
            assertThat(fixture.sourceAuthority.registrations).hasValue(0);
        }
    }

    private static final class OriginalTaskHarness {
        final String executionId = "original-task-execution-" + UUID.randomUUID();
        final String taskId = "original-task";
        final WorkerInfo worker = worker("worker-a");
        final CoordinatorTaskTracker tasks = new CoordinatorTaskTracker();
        final NativeWriteCommitTracker writes = new NativeWriteCommitTracker();
        final FrameObjectProvider accessor = new FrameObjectProvider();
        final ObjectLocation location = location();
        final SubmitTaskRequest request;

        private OriginalTaskHarness(CoordinatorMetaRuntime runtime, int partitionCount) throws Exception {
            var table = new QualifiedTableName("catalog", "db", "records");
            var schema = ProtocolChecksums.sha256(new byte[]{1});
            var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog")
                    .setConnectorProvider("lance").setCatalogIncarnationId("deployment")
                    .setCatalogRevision(1).setConfigurationFingerprint(schema).build();
            var logical = ByteString.copyFromUtf8("bounded-original-arrow-schema-fixture");
            var allocation = OriginalArrowInputAllocation.newBuilder().setWriteId("write-id")
                    .setGeneration("generation").setDatasetSchemaFenceSha256(schema)
                    .addWriteColumnNames("blob").setLogicalSchemaIpc(logical)
                    .setLogicalSchemaSha256(ProtocolChecksums.sha256(logical)).setMaximumRows(2)
                    .setMaximumObjectBytes(4096).setMaximumTotalBytes(8192).setMaximumObjects(2).build();
            var payload = ByteString.copyFromUtf8("exact original output fixture");
            var snapshot = AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog)
                    .setDatasetUri("s3://bucket/table.lance").setVersion(1).setTenantId("tenant-1")
                    .setPhysicalSchemaSha256(schema).setClosureProfileValue(2)
                    .setExactRevisionScopeSha256(schema.getDigest()).build();
            var original = LanceWriteBinding.newBuilder().setDatasetUri("s3://bucket/table.lance")
                    .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                    .setExpectedReadVersion(1).setSchemaFenceSha256(schema).setWriteId("write-id")
                    .setGeneration("generation").setCatalog(catalog)
                    .setAllocationStagingPrefix("_pangrova/staging")
                    .setTransactionStagingPrefix("_pangrova/staging").addWriteColumnNames("blob")
                    .setBaseSnapshot(snapshot).setOriginalInputAllocation(allocation)
                    .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                            .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                            .addWriteColumnNames("blob")).build();
            var fence = runtime.currentProcessFence();
            var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(executionId).setTaskId(taskId)
                    .setStageId(0).setPartitionId(0).setPlanEpoch(1).setFencingToken(1)
                    .setControlEpoch(runtime.executionAuthorityEpoch())
                    .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                            .setOwnerId(fence.getIdentity().getCoordinatorId())
                            .setOwnerIncarnation(fence.getIdentity().getIncarnation())
                            .setFencingToken(3))
                    .setWorkerExecutionIdentity(worker.workerExecutionIdentity().toProto()).build();
            var plan = ByteString.copyFrom(new byte[]{1});
            var initial = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setAttempt(attempt).setSubstraitPlan(plan)
                    .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                    .setDeadlineEpochMs(Instant.now().plusSeconds(120).toEpochMilli())
                    .setTaskKind(TaskKind.TASK_KIND_WRITE)
                    .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder()
                            .setTenantId("tenant-1").setPrincipal("writer"))
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant")
                            .setCpuSlots(1).setNativeMemoryBytes(1_048_576).setSpillBytes(8192)
                            .setObjectStoreWriteBytes(8192))
                    .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(
                            WriteTaskOptions.newBuilder().setTargetTable(table.toString())
                                    .setWriteMode("INSERT").setOutputBinding(
                                            WriteOutputBinding.newBuilder().setLance(original))))
                    .build();
            request = bind(initial);
            writes.registerWriteContext(executionId, "catalog", new ConnectorOutputTableHandle() { },
                    new ConnectorSession() {
                        @Override public String getUser() { return "writer"; }
                        @Override public Optional<String> getCatalog() { return Optional.of("catalog"); }
                        @Override public Optional<String> getSchema() { return Optional.of("db"); }
                        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-1"); }
                        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                                getQueryAuthority() { return Optional.empty(); }
                    }, WriteOutputBinding.newBuilder().setLance(original).build().toByteArray(),
                    authorizationReceipt(), new WriteAllocationIntent("INSERT", Map.of()), null, null);
            tasks.registerTask(executionId, taskId);
            tasks.registerTaskRequest(taskId, request);
            for (int partition = 1; partition < partitionCount; partition++) {
                var id = taskId + "-" + partition;
                var next = attempt.toBuilder().setTaskId(id).setPartitionId(partition);
                tasks.registerTask(executionId, id);
                tasks.registerTaskRequest(id, bind(initial.toBuilder().setAttempt(next).build()));
            }
        }

        private static SubmitTaskRequest bind(TaskRequest input) {
            var original = input.getExecutionOptions().getWrite().getOutputBinding().getLance();
            String root = original.getDatasetUri() + "/"
                    + org.pangrova.protocol.catalog.NativeWriteBinder.attemptPrefix(
                            original.getAllocationStagingPrefix(), input.getAttempt()) + "/original-arrow";
            var storage = ArtifactStorageAuthority.newBuilder().setCatalog(original.getCatalog()).setRootUri(root)
                    .setRequireS3Version(true)
                    .setExactRevisionScopeSha256(original.getBaseSnapshot().getExactRevisionScopeSha256()).build();
            return SubmitTaskRequest.from(OriginalArrowInputTaskPlan.bind(
                    input, original.getOriginalInputAllocation(), storage));
        }

        SubmitTaskRequest withAttempt(java.util.function.UnaryOperator<TaskAttemptId.Builder> change) {
            var base = request.taskRequest();
            var builder = base.getAttempt().toBuilder();
            change.apply(builder);
            return SubmitTaskRequest.from(base.toBuilder().setAttempt(builder).build());
        }

        static OriginalTaskHarness create(CoordinatorMetaRuntime runtime) throws Exception {
            return new OriginalTaskHarness(runtime, 1);
        }

        static ObjectLocation location() {
            return ObjectLocation.forRoot("source-frames", StorageType.S3,
                    "s3://bucket/private/source-frames", "https://fixture.invalid", "region",
                    Map.of(), Map.of());
        }

        static FrameObjectProvider frameProvider() { return new FrameObjectProvider(); }

        static ObjectStoreAccessorProvider foreignProvider() {
            return new FrameObjectProvider(StorageType.OSS, ObjectLocation.forRoot("foreign", StorageType.OSS,
                    "oss://bucket/private/source-frames", "https://fixture.invalid", "region",
                    Map.of(), Map.of()));
        }

        private static WriteAuthorizationReceipt authorizationReceipt() {
            var table = new QualifiedTableName("catalog", "db", "records");
            var declaration = new WriteDeclarationSnapshot(table, "ab".repeat(32), "cd".repeat(32), false);
            var scope = new DeferredAuthorizationScope(java.util.List.of(
                    new DeferredAuthorizationScope.TablePermission(table, java.util.Set.of(),
                            Privilege.INSERT, AuthorizedReadMode.NONE,
                            DeferredAuthorizationScope.PolicySnapshot.empty())),
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, java.util.List.of())));
            return DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
        }

        private static WorkerInfo worker(String id) {
            var identity = new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                    "00000000-0000-0000-0000-000000000002");
            return new WorkerInfo(id, "worker.example", 8090, 8091, 0,
                    org.pangrova.scheduler.api.enums.HealthState.ACTIVE,
                    org.pangrova.common.enums.MemoryPressure.NONE, 0.1, 0, 4L * 1024 * 1024 * 1024,
                    Instant.now(), 0.9, null, 2, null, List.of(), null,
                    org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory(), 0, identity);
        }
    }

    private static final class FrameObjectProvider implements ObjectStoreAccessorProvider {
        final StorageType storage;
        final ObjectLocation externalLocation;
        final AtomicInteger puts = new AtomicInteger();
        final AtomicInteger reusedHeads = new AtomicInteger();
        final AtomicInteger verifiedHeads = new AtomicInteger();
        private final java.util.concurrent.ConcurrentHashMap<String, ExactObjectRevision> revisions =
                new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.concurrent.ConcurrentHashMap<String, AtomicReference<byte[]>> contents =
                new java.util.concurrent.ConcurrentHashMap<>();
        private final ObjectStoreAccessor accessor;

        FrameObjectProvider() {
            this(StorageType.S3, null);
        }

        FrameObjectProvider(StorageType storage, ObjectLocation externalLocation) {
            this.storage = storage;
            this.externalLocation = externalLocation;
            this.accessor = (ObjectStoreAccessor) Proxy.newProxyInstance(
                    ObjectStoreAccessor.class.getClassLoader(), new Class<?>[]{ObjectStoreAccessor.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "storageType" -> storage;
                        case "supportsReservedPut", "supportsExactVersionReads", "supportsExactConditionalCreate" -> true;
                        case "requireReservedPutTarget" -> ((ObjectLocation) args[0])
                                .exactTarget((String) args[1], (Long) args[2]);
                        case "headExactVersion" -> {
                            String path = (String) args[1];
                            ExactObjectRevision existing = revisions.get(path);
                            if (existing == null) {
                                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND,
                                        "absent exact frame");
                            }
                            reusedHeads.incrementAndGet();
                            yield existing;
                        }
                        case "putReservedRevision" -> {
                            assertThat(args).hasSize(6);
                            assertThat((Duration) args[5]).isPositive();
                            ObjectLocation route = (ObjectLocation) args[0];
                            String path = (String) args[1];
                            byte[] bytes = ((java.io.InputStream) args[2]).readAllBytes();
                            int ordinal = puts.incrementAndGet();
                            String version = "source-frame-version-" + ordinal;
                            var revision = route.exactTarget(path, (long) bytes.length).acknowledged(version);
                            revisions.put(path, revision);
                            contents.computeIfAbsent(path, ignored -> new AtomicReference<>()).set(bytes);
                            yield revision;
                        }
                        case "statReservedRevision" -> {
                            ObjectLocation route = (ObjectLocation) args[0];
                            ExactObjectRevision revision = (ExactObjectRevision) args[1];
                            byte[] bytes = contents.get(route.requireRevisionPath(storage, revision)).get();
                            verifiedHeads.incrementAndGet();
                            yield new FileStat(route.requireRevisionPath(storage, revision), bytes.length,
                                    Instant.now(), null, null, revision.versionId(), null, revision.versionId());
                        }
                        case "openRevisionRange" -> {
                            ObjectLocation route = (ObjectLocation) args[0];
                            ExactObjectRevision revision = (ExactObjectRevision) args[1];
                            long offset = (Long) args[2];
                            long length = (Long) args[3];
                            byte[] bytes = contents.get(route.requireRevisionPath(storage, revision)).get();
                            byte[] slice = java.util.Arrays.copyOfRange(bytes, Math.toIntExact(offset),
                                    Math.toIntExact(offset + length));
                            yield new ExactObjectReadStream(new ByteArrayInputStream(slice), () -> {}, slice.length);
                        }
                        default -> throw new AssertionError("Unexpected frame provider operation: " + method.getName());
                    });
        }

        @Override public StorageType storageType() { return storage; }
        @Override public ObjectStoreAccessor accessor(org.pangrova.filesystem.api.profile.StorageProfile profile) {
            return accessor;
        }
        @Override public void close() { }
    }

    private static final class SourceAuthorityTaskService
            extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger registrations = new AtomicInteger();
        volatile RegisterOriginalSourceTaskRequest last;
        volatile boolean denied;
        volatile boolean unavailable;

        @Override
        public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (!"authentication-issuer".equals(CLIENT_LEAF.get())
                    || request.getExpectedRole()
                    != org.pangrova.protocol.meta.v1.RootEnrollmentRole
                        .ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER) {
                out.onNext(ReadCurrentSourceActorResponse.getDefaultInstance());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(
                    CurrentSourceActorObservation.newBuilder()
                            .setRoute(request.getRoute())
                            .setRootRoute(request.getRoute().toBuilder().setScopeId(
                                    ByteString.copyFromUtf8("system/root-directory/v1")))
                            .setRegistryRoute(request.getRoute()).setApplied(log(100))
                            .setObservedAt(at(now.minusMillis(10))).setExpiresAt(at(now.plusSeconds(2)))
                            .setRole(org.pangrova.protocol.meta.v1.RootEnrollmentRole
                                    .ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER)
                            .setCertificateSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("11".repeat(32))))
                            .setEnrollmentRevision(7)
                            .setEnrollmentSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("22".repeat(32))))
                            .setPermanentProcessSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("33".repeat(32)))).build()).build());
            out.onCompleted();
        }

        volatile List<SourceCatalogAclGrant> catalogAclGrants = List.of();
        volatile SourceCatalogAclCatalog catalogAclCatalog = SourceCatalogAclCatalog.newBuilder()
                .setCatalogName("lake").setCatalogIncarnation("catalog-inc")
                .setDescriptorRevision(7).setDescriptorSha256(ByteString.copyFrom(new byte[32]))
                .setProvider("lance").setCatalogType("CONNECTOR").setCatalogState("ACTIVE")
                .setDeploymentUse("SERVING").addAllowedTenants("tenant-a").build();
        volatile String catalogAclTenant = "tenant-a";
        volatile String catalogAclPrincipal = "alice";
        volatile boolean catalogAclUnavailable;
        volatile SourceAuthorityUnavailable.Reason catalogAclUnavailableReason =
                SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
        volatile long catalogAclRevision = 1;
        volatile ReadSourceCatalogAclRequest lastCatalogAcl;

        @Override
        public void readSourceCatalogAcl(ReadSourceCatalogAclRequest request,
                StreamObserver<ReadSourceCatalogAclResponse> out) {
            lastCatalogAcl = request;
            if (catalogAclUnavailable) {
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(catalogAclUnavailableReason)).build());
                out.onCompleted();
                return;
            }
            String requestTenant = request.getResolveTenantFromPrincipal()
                    ? catalogAclTenant : request.getTenant();
            if (!requestTenant.equals(catalogAclTenant)
                    || !request.getPrincipal().equals(catalogAclPrincipal)) {
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().minusMillis(10);
            boolean checked = request.getPrivilege()
                    != SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_UNSPECIFIED
                    || request.hasFileCheck();
            var observation = SourceCatalogAclObservation.newBuilder()
                    .setRoute(request.getRoute()).setApplied(log(100))
                    .setObservedAt(at(now)).setObservationExpiresAt(at(now.plusSeconds(4)))
                    .setAuthorizationRevision(catalogAclRevision)
                    .setTenant(requestTenant).setPrincipal(request.getPrincipal())
                    .setTenantActive(true).addAllowedCatalogs("lake")
                    .addAllowedSchemas("mixed").addAllowedSchemas("raw")
                    .setMembershipRole("member").addDirectRoles("reader")
                    .addRoleGrants(SourceCatalogAclRole.newBuilder().setRole("reader")
                            .addAllGrants(catalogAclGrants))
                    .addCatalogs(catalogAclCatalog)
                    .setChecked(checked).setAuthorized(false);
            out.onNext(ReadSourceCatalogAclResponse.newBuilder().setObservation(observation).build());
            out.onCompleted();
        }

        @Override
        public void registerOriginalSourceTask(RegisterOriginalSourceTaskRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            registrations.incrementAndGet();
            last = request;
            if (denied) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            if (unavailable) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.NO_QUORUM)).build());
                out.onCompleted();
                return;
            }
            var digest = Sha256Digests.sha256();
            digest.update("PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0"
                    .getBytes(StandardCharsets.US_ASCII));
            digest.update(request.toByteArray());
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(ByteString.copyFrom(digest.digest()))
                    .setIntentSha256(ByteString.copyFromUtf8("i".repeat(32)))
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(7)
                    .setTaskProgress(SourceTaskProgressOutcome.newBuilder().setAction(5)
                            .setStateSha256(ByteString.copyFromUtf8("a".repeat(32)))).build();
            out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override
        public void mutateSourceAuthority(org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse> out) {
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(7);
            if (request.hasFileSpace()) {
                receipt.setFileSpace(org.pangrova.protocol.meta.v1.SourceFileSpaceOutcome.newBuilder()
                        .setAction(1).setChanged(true).setSpace(fileSpaceObservation()));
            } else if (request.hasStorageProfile()) {
                receipt.setStorageProfile(org.pangrova.protocol.meta.v1.SourceStorageProfileOutcome.newBuilder()
                        .setAction(1).setChanged(true).setProfile(profileObservation()));
            }
            out.onNext(org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse.newBuilder()
                    .setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override
        public void readFileRegistry(org.pangrova.protocol.meta.v1.ReadFileRegistryRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ReadFileRegistryResponse> out) {
            var response = org.pangrova.protocol.meta.v1.ReadFileRegistryResponse.newBuilder()
                    .setRoute(request.getRoute());
            var cut = org.pangrova.protocol.meta.v1.FileRegistryCut.newBuilder()
                    .setApplied(log(100)).setObservedAt(at(Instant.now().minusMillis(10)));
            if (request.hasListFileSpaces()) {
                response.setFileSpaces(org.pangrova.protocol.meta.v1.FileRegistryFileSpaceListObservation
                        .newBuilder().addSpaces(fileSpaceObservation()).setCut(cut));
            } else if (request.hasStorageProfileCurrent() || request.hasStorageProfileRevision()) {
                response.setStorageProfile(org.pangrova.protocol.meta.v1.FileRegistryStorageProfileObservation
                        .newBuilder().setProfile(profileObservation()).setCut(cut));
            } else if (request.hasListStorageProfiles()) {
                response.setStorageProfiles(org.pangrova.protocol.meta.v1.FileRegistryStorageProfileListObservation
                        .newBuilder().addProfiles(profileObservation()).setCut(cut));
            } else if (request.hasFileSpaceById() || request.hasFileSpaceByName()) {
                response.setFileSpace(org.pangrova.protocol.meta.v1.FileRegistryFileSpaceObservation
                        .newBuilder().setSpace(fileSpaceObservation()).setCut(cut));
            } else {
                response.setMissing(org.pangrova.protocol.meta.v1.FileRegistryMissing.newBuilder().setCut(cut));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private static org.pangrova.protocol.meta.v1.FileRegistryFileSpace fileSpaceObservation() {
            Instant created = Instant.ofEpochSecond(1_700_000_000L);
            return org.pangrova.protocol.meta.v1.FileRegistryFileSpace.newBuilder()
                    .setFileSpaceId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                            .putLong(SOURCE_FILE_SPACE_ID.getMostSignificantBits())
                            .putLong(SOURCE_FILE_SPACE_ID.getLeastSignificantBits()).array()))
                    .setSpaceType(2).setCatalog("lake").setSchema("raw").setName("events")
                    .setExternal(false).setStorageProfile("").setLocation("")
                    .setManagedRoot("managed/stages/" + SOURCE_FILE_SPACE_ID).setDirectoryEnabled(true)
                    .setComment("first").setOwner("writer").setCreatedAt(at(created))
                    .setUpdatedAt(at(created)).build();
        }

        private static org.pangrova.protocol.meta.v1.FileRegistryStorageProfile profileObservation() {
            var id = java.util.UUID.fromString("11111111-2222-3333-4444-555555555555");
            return org.pangrova.protocol.meta.v1.FileRegistryStorageProfile.newBuilder()
                    .setName("media").setStorageType(2).setBucket("bucket").setPrefix("prefix")
                    .setEndpoint("https://s3.example").setRegion("us-east-1")
                    .addOptions(org.pangrova.protocol.meta.v1.FileRegistryStorageProfileOption.newBuilder()
                            .setKey("expected-bucket-owner").setValue("123456789012"))
                    .addOptions(org.pangrova.protocol.meta.v1.FileRegistryStorageProfileOption.newBuilder()
                            .setKey("path-style-access").setValue("false"))
                    .setIncarnationId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                            .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array()))
                    .setRevision(1).build();
        }
    }

    private static final class JournalService extends QueryJournalServiceGrpc.QueryJournalServiceImplBase {
        private final String providerLeaf;
        JournalService(String providerLeaf) { this.providerLeaf = providerLeaf; }

        @Override
        public void readCurrentJournalProviderActor(ReadCurrentJournalProviderActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (!"query-journal-provider".equals(CLIENT_LEAF.get())) {
                out.onNext(ReadCurrentSourceActorResponse.getDefaultInstance());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(
                    CurrentSourceActorObservation.newBuilder()
                            .setRoute(request.getExecutionRoute())
                            .setRootRoute(request.getExecutionRoute().toBuilder().setScopeId(
                                    ByteString.copyFromUtf8("system/root-directory/v1")))
                            .setRegistryRoute(request.getExecutionRoute()).setApplied(log(100))
                            .setObservedAt(at(now.minusMillis(10))).setExpiresAt(at(now.plusSeconds(2)))
                            .setRole(org.pangrova.protocol.meta.v1.RootEnrollmentRole
                                    .ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER)
                            .setCertificateSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex(providerLeaf)))
                            .setEnrollmentRevision(9)
                            .setEnrollmentSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("44".repeat(32))))
                            .setPermanentProcessSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("55".repeat(32)))).build()).build());
            out.onCompleted();
        }
    }

    private static final class LeafInterceptor implements ServerInterceptor {
        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
                Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            String label = "";
            SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            try {
                Certificate peer = session == null ? null : session.getPeerCertificates()[0];
                if (peer instanceof java.security.cert.X509Certificate x509) {
                    label = x509.getSubjectX500Principal().getName().contains("authentication-issuer")
                            ? "authentication-issuer"
                            : x509.getSubjectX500Principal().getName().contains("query-journal-provider")
                                ? "query-journal-provider" : "other";
                }
            } catch (Exception ignored) {
                label = "invalid";
            }
            return Contexts.interceptCall(Context.current().withValue(CLIENT_LEAF, label), call, headers, next);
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
    void metaCatalogAclAuthorityDrivesShowMetadataAndFailsClosedWithoutLocalFallback() throws Exception {
        try (var fixture = new Fixture()) {
            var projection = new MetaCatalogDeploymentProjection();
            var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                    "lake", org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "lance",
                    org.pangrova.metadata.api.enums.CatalogState.ACTIVE,
                    Map.of("warehouse", "s3://bucket/lake"), "", java.util.Set.of("tenant-a"),
                    "catalog-inc", 7, org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING);
            projection.install(List.of(descriptor), 8);
            try (var cache = new org.pangrova.metadata.cache.TieredMetadataCache()) {
                var registry = new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                        org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(),
                        projection, d -> new org.pangrova.metadata.connector.ConnectorCatalogHandle(
                                d, new MetadataInventoryConnector()), null, null);
                registry.initialize();
                try {
                    fixture.runtime.start(18080);
                    var authority = new CoordinatorMetaCatalogAuthority(fixture.runtime);
                    var executor = new org.pangrova.coordinator.query.statement.ShowDescribeExecutor(
                            registry, null, authority);
                    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                    fixture.sourceAuthority.catalogAclCatalog = SourceCatalogAclCatalog.newBuilder()
                            .setCatalogName("lake").setCatalogIncarnation("catalog-inc")
                            .setDescriptorRevision(7)
                            .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("aa".repeat(32))))
                            .setProvider("lance").setCatalogType("CONNECTOR")
                            .setCatalogState("ACTIVE").setDeploymentUse("SERVING")
                            .addAllowedTenants("tenant-a").build();
                    fixture.sourceAuthority.catalogAclGrants = List.of(catalogGrant(1, "SELECT",
                            "CATALOG", "lake", null, null, now));
                    var session = metadataSession("tenant-a");
                    assertThat(executor.executeShowCatalogs(session))
                            .extracting(row -> row.getString("catalog_name"))
                            .containsExactly("lake");
                    assertThat(executor.describeCatalog("lake", session)
                            .getString("catalog_name")).isEqualTo("lake");

                    fixture.sourceAuthority.catalogAclGrants = List.of(
                            catalogGrant(10, "SELECT", "SCHEMA", "lake", "raw", null, now),
                            catalogGrant(11, "SELECT", "TABLE", "lake", "mixed", "events", now));
                    assertThat(executor.executeShowSchemas(
                            new org.pangrova.parser.api.ast.ShowSchemasStatement("lake"), session))
                            .extracting(row -> row.getString("schema_name")).containsExactly("raw");
                    assertThat(executor.executeShowTables(
                            new org.pangrova.parser.api.ast.statement.ShowTablesStatement(
                                    List.of("lake", "mixed")), session))
                            .extracting(row -> row.getString("table_name")).containsExactly("events");
                    assertThat(executor.executeShowTables(
                            new org.pangrova.parser.api.ast.statement.ShowTablesStatement(
                                    List.of("lake", "hidden")), session)).isEmpty();

                    // Revocation immediately changes visibility through the current Meta ACL revision.
                    fixture.sourceAuthority.catalogAclGrants = List.of();
                    fixture.sourceAuthority.catalogAclRevision = 2;
                    assertThat(executor.executeShowCatalogs(session)).isEmpty();
                    assertThat(executor.executeShowTables(
                            new org.pangrova.parser.api.ast.statement.ShowTablesStatement(
                                    List.of("lake", "mixed")), session)).isEmpty();

                    // Foreign tenant / unauthenticated scope is denied, never served from local projection.
                    assertThatThrownBy(() -> executor.executeShowCatalogs(metadataSession("tenant-b")))
                            .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
                    assertThatThrownBy(() -> executor.executeShowSchemas(
                            new org.pangrova.parser.api.ast.ShowSchemasStatement("lake"),
                            metadataSession("tenant-b")))
                            .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);

                    // Unavailable authority fails closed even though the local projection is populated.
                    fixture.sourceAuthority.catalogAclUnavailableReason =
                            SourceAuthorityUnavailable.Reason.UNAVAILABLE;
                    fixture.sourceAuthority.catalogAclUnavailable = true;
                    assertThatThrownBy(() -> executor.executeShowCatalogs(session))
                            .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
                    fixture.sourceAuthority.catalogAclUnavailable = false;

                    // A stale local baseline revision is rejected instead of serving stale metadata.
                    fixture.sourceAuthority.catalogAclGrants = List.of(catalogGrant(1, "SELECT",
                            "CATALOG", "lake", null, null, now));
                    fixture.sourceAuthority.catalogAclCatalog = fixture.sourceAuthority.catalogAclCatalog
                            .toBuilder().setDescriptorRevision(8).build();
                    assertThatThrownBy(() -> executor.executeShowCatalogs(session))
                            .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
                } finally {
                    registry.shutdown();
                }
            }
        }
    }

    private static SourceCatalogAclGrant catalogGrant(long id, String privilege, String objectType,
            String catalog, String schema, String table, Instant now) {
        var builder = SourceCatalogAclGrant.newBuilder().setId(id).setPrivilege(privilege)
                .setObjectType(objectType).setCatalog(catalog).setGrantedAt(at(now));
        if (schema != null) builder.setSchema(schema);
        if (table != null) builder.setTable(table);
        return builder.build();
    }

    private static QuerySession metadataSession(String tenant) {
        return new QuerySession("query-metadata", Map.of(), new UserIdentity("alice", java.util.Set.of(),
                Map.of(), Instant.EPOCH), tenant, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static final class MetadataInventoryConnector implements org.pangrova.connector.api.plugin.Connector {
        @Override public org.pangrova.connector.api.metadata.ConnectorMetadata getMetadata(
                org.pangrova.connector.api.session.ConnectorSession session) {
            return new InventoryMetadata();
        }
        @Override public org.pangrova.connector.api.metadata.ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException();
        }
        @Override public org.pangrova.connector.api.data.ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
    }

    private static final class InventoryMetadata implements org.pangrova.connector.api.metadata.ConnectorMetadata {
        @Override public List<String> listSchemaNames(org.pangrova.connector.api.session.ConnectorSession session) {
            return List.of("raw", "mixed", "hidden");
        }
        @Override public void createSchema(org.pangrova.connector.api.session.ConnectorSession session,
                String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException();
        }
        @Override public Optional<Map<String, String>> schemaProperties(
                org.pangrova.connector.api.session.ConnectorSession session, String schemaName) {
            throw new org.pangrova.connector.api.exception.SchemaNotFoundException(schemaName);
        }
        @Override public List<org.pangrova.connector.api.metadata.table.SchemaTableName> listTables(
                org.pangrova.connector.api.session.ConnectorSession session, Optional<String> schema) {
            if (schema.isEmpty()) return List.of();
            return switch (schema.orElseThrow()) {
                case "raw" -> List.of(new org.pangrova.connector.api.metadata.table.SchemaTableName("raw", "events"),
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("raw", "secret"));
                case "mixed" -> List.of(
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("mixed", "events"),
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("mixed", "secret"));
                case "hidden" -> List.of(
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("hidden", "hidden_table"));
                default -> List.of();
            };
        }
        @Override public org.pangrova.connector.api.metadata.table.ConnectorTableHandle getTableHandle(
                org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.connector.api.metadata.table.SchemaTableName name) {
            return null;
        }
        @Override public org.pangrova.connector.api.metadata.table.ConnectorTableMetadata getTableMetadata(
                org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
            return null;
        }
        @Override public Map<String, org.pangrova.connector.api.metadata.table.ColumnHandle> getColumnHandles(
                org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
            return Map.of();
        }
        @Override public org.pangrova.connector.api.metadata.table.TableStatistics getTableStatistics(
                org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
            return org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN;
        }
    }

    @Test
    void dedicatedIssuerAndJournalProviderChannelsUseSelectedMtls() throws Exception {
        try (var fixture = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
            var issuerActor = fixture.runtime.sourceIssuerAuthority().currentIssuerActor(deadline,
                    MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
            assertThat(issuerActor).isNotNull();
            var providerActor = fixture.runtime.queryJournalProviderAuthority().currentProviderActor(deadline,
                    MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
            assertThat(providerActor).isNotNull();
            assertThatThrownBy(() -> fixture.runtime.coordinatorQueryJournalAuthority()
                    .currentProviderActor(deadline, MetaCallDeadline.start(deadline, Duration.ofSeconds(10))))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
            var missing = new CoordinatorBootstrap(CoordinatorBootstrapConfig.withDefaults("meta-no-sql", 0));
            missing.configureMetaDeployment(fixture.settings);
            assertThatThrownBy(missing::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("meta.client.authentication-issuer");
        }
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
    void fileRegistryAdaptersUseAuthenticatedCoordinatorEnrollmentAndExactSourceRoute() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var spaces = new MetaFileSpaceRegistry(fixture.runtime);
            var profiles = new MetaStorageProfileRegistry(fixture.runtime);
            var definition = new org.pangrova.file.api.space.FileSpaceDefinition(
                    org.pangrova.file.api.enums.FileSpaceType.STAGE, "lake", "raw", "events",
                    false, "", "", true, "first", "writer");
            var created = spaces.create(definition, false);
            assertThat(created.id()).isEqualTo(SOURCE_FILE_SPACE_ID);
            assertThat(created.managedRoot()).isEqualTo("managed/stages/" + SOURCE_FILE_SPACE_ID);
            assertThat(spaces.find(org.pangrova.file.api.enums.FileSpaceType.STAGE, "lake", "raw", "events"))
                    .contains(created);
            assertThat(spaces.find(created.id())).contains(created);
            assertThat(spaces.list(org.pangrova.file.api.enums.FileSpaceType.STAGE, "lake", "raw"))
                    .containsExactly(created);
            var profile = new org.pangrova.filesystem.api.profile.StorageProfile("media",
                    StorageType.S3, "bucket", "prefix", "https://s3.example", "us-east-1", Map.of(),
                    Map.of("expected-bucket-owner", "123456789012", "path-style-access", "false"));
            assertThat(profiles.createIfAbsent(profile)).isTrue();
            var current = profiles.getCurrentRevision("media").orElseThrow();
            assertThat(current.revision()).isEqualTo(1);
            assertThat(current.incarnationId()).isEqualTo("11111111-2222-3333-4444-555555555555");
            assertThat(profiles.findRevision("media", current.incarnationId(), 1)).contains(current);
            assertThat(profiles.get("media")).contains(profile);
            assertThat(profiles.list()).containsExactly(profile);
            assertThat(profiles.resolveByUrl("s3://bucket/prefix/object.parquet")).contains(profile);
        }
    }

    @Test
    void metaFileAuthorityDrivesFileAclTenantAndReadWriteGrantLifecycle() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            fixture.sourceAuthority.catalogAclCatalog = fixture.sourceAuthority.catalogAclCatalog.toBuilder()
                    .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("aa".repeat(32)))).build();
            fixture.sourceAuthority.catalogAclGrants = List.of(
                    catalogGrant(1, "USAGE_STAGE", "STAGE", "lake", "raw", "events", now),
                    catalogGrant(2, "READ_STAGE", "STAGE", "lake", "raw", "events", now),
                    catalogGrant(3, "CREATE_STAGE", "SCHEMA", "lake", "raw", null, now));
            var authority = new CoordinatorMetaFileAuthority(fixture.runtime);
            org.pangrova.security.api.authorization.AccessControl delegate =
                    (org.pangrova.security.api.authorization.AccessControl) Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[]{org.pangrova.security.api.authorization.AccessControl.class},
                            (proxy, method, args) -> {
                                throw new AssertionError("Unexpected non-FILE ACL delegation: "
                                        + method.getName());
                            });
            var accessControl = new CoordinatorMetaFileAccessControl(authority, delegate);
            var spaces = new MetaFileSpaceRegistry(fixture.runtime);
            var profiles = new MetaStorageProfileRegistry(fixture.runtime);
            var stage = spaces.create(new org.pangrova.file.api.space.FileSpaceDefinition(
                    org.pangrova.file.api.enums.FileSpaceType.STAGE, "lake", "raw", "events",
                    false, "", "", true, "first", "writer"), false);
            assertThat(profiles.createIfAbsent(new org.pangrova.filesystem.api.profile.StorageProfile(
                    "media", StorageType.S3, "bucket", "prefix", "https://s3.example", "us-east-1",
                    Map.of(), Map.of()))).isTrue();
            var events = new ArrayList<org.pangrova.security.api.audit.AuditEvent>();
            var context = new org.pangrova.file.access.FileSpaceAccessService.FileSpaceAccessContext(
                    "media", Duration.ofMinutes(5), () -> 1_000_000L,
                    () -> List.of("http://worker:8080"),
                    new org.pangrova.file.access.FileGrantAudit(events::add),
                    "file-access-secret", authority);
            var service = new org.pangrova.file.access.FileSpaceAccessService(
                    spaces, profiles, accessControl, context);
            var claimless = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);

            var read = service.grant(claimless, "stages", "lake", "raw", "events", "dir/file.txt", "read");
            assertThat(read.operation()).isEqualTo("read");
            assertThat(read.path()).isEqualTo("dir/file.txt");
            assertThat(read.workerUrl()).isEqualTo("http://worker:8080");
            var descriptor = org.pangrova.common.json.JsonMapperFactory.create().readTree(
                    java.util.Base64.getUrlDecoder().decode(read.descriptor()));
            assertThat(descriptor.path("tenantId").textValue()).isEqualTo("tenant-a");
            assertThat(descriptor.path("subject").textValue()).isEqualTo("alice");
            assertThat(descriptor.path("path").textValue()).isEqualTo("dir/file.txt");
            assertThat(events).hasSize(1);
            assertThat(events.get(0).properties()).containsEntry("tenant_id", "tenant-a");
            assertThat(authority.resolve(claimless, stage).attributes()).containsEntry("tenant_id", "tenant-a");

            assertThatThrownBy(() -> service.grant(
                    new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-b"),
                            Instant.EPOCH), "stages", "lake", "raw", "events", "dir/file.txt", "read"))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            assertThatThrownBy(() -> service.grant(claimless, "stages", "lake", "raw", "events",
                    "dir/file.txt", "write"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThatThrownBy(() -> accessControl.checkCanReadStage(claimless, "lake", "hidden", "events"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThatThrownBy(() -> accessControl.checkCanReadVolume(
                    claimless, "lake", "raw", "events"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);

            fixture.sourceAuthority.catalogAclRevision = 2;
            fixture.sourceAuthority.catalogAclGrants = List.of(
                    catalogGrant(1, "USAGE_STAGE", "STAGE", "lake", "raw", "events", now),
                    catalogGrant(2, "READ_STAGE", "STAGE", "lake", "raw", "events", now),
                    catalogGrant(4, "WRITE_STAGE", "STAGE", "lake", "raw", "events", now));
            assertThat(service.grant(claimless, "stages", "lake", "raw", "events", "dir/file.txt",
                    "write").operation()).isEqualTo("write");
            var selected = service.selectStage(claimless, "lake", "raw", "events", "dir/file.txt", false);
            assertThat(service.stageDelete(claimless, "lake", "raw", "events", selected, "dir/file.txt")
                    .operation()).isEqualTo("delete");

            // Revocation is observed on the next read boundary; no local ACL copy survives.
            fixture.sourceAuthority.catalogAclRevision = 3;
            fixture.sourceAuthority.catalogAclGrants = List.of();
            assertThatThrownBy(() -> service.grant(claimless, "stages", "lake", "raw", "events",
                    "dir/file.txt", "read"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);

            fixture.sourceAuthority.catalogAclRevision = 4;
            fixture.sourceAuthority.catalogAclGrants = List.of(
                    catalogGrant(5, "READ_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, null, now),
                    catalogGrant(6, "CREATE_STAGE", "SCHEMA", "lake", "raw", null, now));
            accessControl.checkCanReadStorageProfile(claimless, "media");
            assertThatThrownBy(() -> accessControl.checkCanManageStorageProfile(claimless, "media"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            accessControl.checkCanCreateStage(claimless, "lake", "raw", "other");
            var createStage = new org.pangrova.parser.syntax.AntlrSqlParser()
                    .parse("CREATE STAGE lake.raw.other");
            org.pangrova.coordinator.query.execution.dispatch.PermissionChecker.check(
                    createStage, metadataSession("tenant-a"), accessControl);

            fixture.sourceAuthority.catalogAclUnavailable = true;
            fixture.sourceAuthority.catalogAclUnavailableReason =
                    SourceAuthorityUnavailable.Reason.UNAVAILABLE;
            assertThatThrownBy(() -> service.grant(claimless, "stages", "lake", "raw", "events",
                    "dir/file.txt", "read"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class);
            fixture.sourceAuthority.catalogAclUnavailable = false;
        }
    }

    private static final java.util.UUID SOURCE_FILE_SPACE_ID =
            java.util.UUID.fromString("01010101-0202-0303-0404-050505050505");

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
        final TestTlsAuthority.Identity issuerIdentity;
        final TestTlsAuthority.Identity providerIdentity;
        final ByteString clientLeaf;
        final MetaSqlSessionSettings sqlSessionSettings;
        final RootService root = new RootService();
        final CoordinatorService coordinator;
        final WorkerService workers = new WorkerService();
        final SourceAuthorityTaskService sourceAuthority = new SourceAuthorityTaskService();
        final Server server;
        final int port;
        final MetaDeploymentSettings settings;
        final CoordinatorMetaRuntime runtime;

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            serverIdentity = authority.issue("meta", "localhost", false);
            clientIdentity = authority.issue("coordinator", "localhost", false);
            issuerIdentity = authority.issue("authentication-issuer", "localhost", false);
            providerIdentity = authority.issue("query-journal-provider", "localhost", false);
            sqlSessionSettings = new MetaSqlSessionSettings(issuerIdentity.certificateChain(),
                    issuerIdentity.privateKey(), providerIdentity.certificateChain(),
                    providerIdentity.privateKey());
            clientLeaf = ByteString.copyFrom(HexFormat.of().parseHex(
                    fingerprint(clientIdentity.certificateChain())));
            coordinator = new CoordinatorService(clientLeaf);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).intercept(new LeafInterceptor())
                    .addService(root).addService(coordinator).addService(workers)
                    .addService(sourceAuthority)
                    .addService(new JournalService(fingerprint(providerIdentity.certificateChain())))
                    .build().start();
            port = server.getPort();
            settings = new MetaDeploymentSettings("localhost", port, CLUSTER, GROUP,
                    "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII), 1, 1, 1,
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain()));
            runtime = new CoordinatorMetaRuntime(settings, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING, sqlSessionSettings);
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
        volatile WorkerSoftTelemetry softSample;
        final AnchorInstant memberRegisteredAt = at(Instant.now().minusMillis(20));

        @Override
        public void readWorkerSoftTelemetry(ReadWorkerSoftTelemetryRequest request,
                StreamObserver<ReadWorkerSoftTelemetryResponse> out) {
            Instant now = Instant.now();
            var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                    .setActivationVersion(1).setApplied(log(5))
                    .setObservedAt(at(now.minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline()).build();
            var response = ReadWorkerSoftTelemetryResponse.newBuilder();
            if (softSample == null) {
                response.setAbsent(WorkerSoftTelemetryAbsent.newBuilder().setCut(cut)
                        .setWorkerId(request.getWorkerId()));
            } else {
                response.setObservation(WorkerSoftTelemetryObservation.newBuilder().setCut(cut)
                        .setLease(member(now).getLease()).setWorkerId(request.getWorkerId())
                        .setSample(softSample));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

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

        private WorkerMemberObservation member(Instant now) {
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
            AnchorInstant registeredAt = memberRegisteredAt;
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
