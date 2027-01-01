package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import jakarta.ws.rs.container.ContainerRequestContext;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.RegisterOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.ManagedIcebergCatalogObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceNames;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableNames;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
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
import org.pangrova.protocol.meta.v1.SourceTenantMembershipObservation;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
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
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundSqlSessionRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.SessionOperation;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigProviderPolicy;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;
import org.pangrova.server.coordinator.bootstrap.catalog.CoordinatorCatalogSynchronizer;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogBaselineInstaller;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.ownership.TableControlRecord;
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
import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogInvalidation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.protocol.meta.v1.ReadSemanticViewRequest;
import org.pangrova.protocol.meta.v1.ReadSemanticViewResponse;
import org.pangrova.protocol.meta.v1.SemanticViewObservation;
import org.pangrova.protocol.meta.v1.SemanticVersionObservation;
import org.pangrova.protocol.meta.v1.SemanticVersionQuery;
import org.pangrova.protocol.meta.v1.SemanticSourceTable;
import org.pangrova.protocol.meta.v1.SemanticStatuses;
import org.pangrova.protocol.meta.v1.SemanticStatusObservation;
import org.pangrova.protocol.meta.v1.SemanticTooMany;
import org.pangrova.protocol.meta.v1.SemanticAbsent;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.version.SemanticViewStore;
import org.pangrova.semantic.version.SemanticViewService;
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
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationPage;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationProgress;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.CoordinatorMemberAbsent;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationResponse;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome;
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
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyResponse;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationResponse;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentRequest;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEndpoint;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.execution.dispatch.DdlLeadershipGuard;
import org.pangrova.query.exception.DdlNotOnLeaderException;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipRequest;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipResponse;
import org.pangrova.protocol.meta.v1.ResolvedScopeRoute;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerResponse;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerObservation;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerPurpose;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource;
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
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerResponse;
import org.pangrova.protocol.meta.v1.WorkerTelemetryPeerGrant;
import org.pangrova.protocol.rest.task.WorkerTelemetryWire;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetryAbsent;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetryObservation;
import org.pangrova.protocol.meta.v1.WorkerTenantUsage;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.protocol.meta.v1.WorkerWatchEvent;
import org.pangrova.protocol.meta.v1.WorkerWatchPage;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import javax.net.ssl.SSLSession;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
    void startUsesTheSelectedMemberAndRejectsAChangedSelfEnrollment() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            var previous = CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                    .setCoordinatorId(COORDINATOR_ID).setIncarnation("old-incarnation"))
                    .setGeneration(1).setToken(1).build();
            fixture.coordinator.predecessor = previous;
            fixture.runtime.start(18080);
            assertThat(fixture.coordinator.registrationPredecessor).isEqualTo(previous);
            var current = fixture.runtime.currentProcessFence();
            assertThat(current.getIdentity().getIncarnation()).isEqualTo(INCARNATION);
            assertThat(current.getGeneration()).isEqualTo(2);
            assertThat(current.getToken()).isEqualTo(2);
            assertThat(fixture.runtime.readCoordinatorEnrollment(Instant.now().plusSeconds(2)).getMemberFence())
                    .isEqualTo(current);
            fixture.coordinator.foreignEnrollment = true;
            try {
                assertThatThrownBy(() -> fixture.runtime.readCoordinatorEnrollment(Instant.now().plusSeconds(2)))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                fixture.coordinator.foreignEnrollment = false;
            }
        }
    }

    @Test
    void peerLookupConfirmsTheOriginalReadyProcessAgainAfterControlLeaseLookup() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            var peer = new ExecutionProcess("remote", "process-2");
            assertThat(fixture.runtime.readLeaderEndpoint(peer)).isEmpty();
            fixture.runtime.start(18080);
            var observed = fixture.runtime.readLeaderEndpoint(peer).orElseThrow();
            var registration = observed.confirm(91).orElseThrow();
            assertThat(registration.coordinatorId()).isEqualTo(peer.ownerId());
            assertThat(registration.incarnation()).isEqualTo(peer.incarnation());
            assertThat(registration.host()).isEqualTo("remote.example");
            assertThat(registration.httpPort()).isEqualTo(8090);
            assertThat(registration.epoch()).isEqualTo(91);
            assertThat(registration.role()).isEqualTo("LEADER");
            assertThat(registration.lastProcessedInvalidationId()).isEqualTo(19);
            assertThat(fixture.runtime.readLeaderEndpoint(new ExecutionProcess(peer.ownerId(), "old"))).isEmpty();
            var lease = new InMemoryDistributedLease();
            lease.tryAcquire("coordinator_leader", peer.leaseHolderId(), Duration.ofSeconds(30)).orElseThrow();
            try (var authority = new CoordinatorExecutionAuthority(new InMemoryExecutionAnchorStore(),
                         COORDINATOR_ID, INCARNATION, Duration.ofSeconds(30));
                    var ha = HighAvailabilityCoordinationService.withExternalMembership(
                            authority, Optional.of(lease), null)) {
                ha.setExternalLeaderLookup(fixture.runtime::readLeaderEndpoint);
                ha.start(COORDINATOR_ID);
                var guard = new DdlLeadershipGuard(ha, COORDINATOR_ID);
                var ddl = new org.pangrova.parser.syntax.AntlrSqlParser().parse("DROP CATALOG lake");
                assertThatThrownBy(() -> guard.requireLeaderForDdl(ddl))
                        .isInstanceOfSatisfying(DdlNotOnLeaderException.class,
                                denied -> assertThat(denied.getLeaderEndpoint()).isEqualTo("http://remote.example:8090"));
                fixture.runtime.beginDrain();
                assertThatThrownBy(() -> guard.requireLeaderForDdl(ddl))
                        .isInstanceOfSatisfying(DdlNotOnLeaderException.class,
                                denied -> assertThat(denied.getLeaderEndpoint()).isNull());
            }
            assertThat(observed.confirm(91)).isEmpty();
            assertThat(fixture.runtime.readLeaderEndpoint(peer)).isEmpty();
        }
    }

    @Test
    void registersRenewsPublishesWorkersDrainsAndRetires() throws Exception {
        try (var fixture = new Fixture()) {
            WorkerManager manager = new WorkerManager(20_000, 60_000, fixture.runtime.workerRegistry(), NATIVE);
            var active = new AtomicInteger();
            manager.addTopologyListener(workers -> active.set(workers.size()));
            fixture.runtime.attachWorkerManager(manager);
            assertThatThrownBy(() -> fixture.runtime.readyQueryOwner(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);
            fixture.runtime.start(18080);

            // The hard transition must already be committed when start returns.
            // Its local grant is suspended during each in-flight renewal.
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY);
            await().atMost(Duration.ofSeconds(2)).until(fixture.runtime::readyLeaseLive);
            await().atMost(Duration.ofSeconds(2)).ignoreException(IllegalStateException.class)
                    .untilAsserted(() -> assertThat(fixture.runtime.readyQueryOwner(executionBudget())).isEqualTo(
                            new QueryOwnerEndpoint(COORDINATOR_ID, INCARNATION, "coordinator.example", 18080)));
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

            var suspended = new java.util.concurrent.CompletableFuture<Boolean>();
            fixture.coordinator.beforeRenewalReply.set(() -> suspended.complete(
                    !fixture.runtime.readyLeaseLive() && !fixture.runtime.registeredLeaseLive()));
            assertThat(suspended.get(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.coordinator.renews.get()).isPositive();
            await().atMost(Duration.ofSeconds(2)).until(fixture.runtime::readyLeaseLive);

            fixture.runtime.beginDrain();
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThatThrownBy(() -> fixture.runtime.readyQueryOwner(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);
            await().atMost(Duration.ofSeconds(2)).until(fixture.runtime::registeredLeaseLive);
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

    private static MetaCallDeadline executionBudget() {
        var cap = Duration.ofSeconds(3);
        return MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(cap), cap);
    }

    @Test
    void directTelemetryReplacesOlderPlacementOnlyWithLiveWorkerLeafAndSequence() throws Exception {
        try (var fixture = manualWorkerRefresh(); var auth = new AuthenticationManager(List.of())) {
            var worker = fixture.authority.issue("telemetry", "localhost", false);
            var service = fixture.workers;
            service.expectedPeer = ByteString.copyFrom(HexFormat.of().parseHex(fingerprint(worker.certificateChain())));
            var registry = fixture.runtime.workerRegistry();
            var manager = new WorkerManager(20_000, 60_000, registry, NATIVE);
            fixture.runtime.attachWorkerManager(manager);
            var tasks = new CoordinatorTaskTracker();
            var queries = org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture.create(manager, tasks);
            var receiver = new org.pangrova.coordinator.query.task.TaskStatusReceiver(
                    org.pangrova.coordinator.query.task.TaskStatusReceiverContext.withoutSpeculation(
                            queries, tasks, manager,
                            new org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal()));
            var context = new CoordinatorHttpServerContext(receiver, null, null, auth, null, manager,
                    null, null, null, null, "private-telemetry", null, null, null, null, null, null, null,
                    null, null, null, null);
            var exchange = new OrdinaryFileCustodyExchange(id -> {
                throw new AssertionError("No FILE request");
            }, new NativeWriteCommitTracker(), ignored -> { throw new AssertionError("No FILE grant"); });
            int port;
            try (var socket = new java.net.ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            var tls = new org.pangrova.coordinator.transport.ShuffleTlsConfig(fixture.serverIdentity.certificateChain(),
                    fixture.serverIdentity.privateKey(), fixture.authority.root(), "localhost");
            var identity = service.member(Instant.now()).getRegistration().getIdentity();
            var binding = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                    identity.getWorkerId(), identity.getAdmissionDomainId(), identity.getIncarnationId());
            var roster = new OrdinaryFileDeployment.Roster(1, port,
                    Map.of(fingerprint(fixture.issuerIdentity.certificateChain()), binding));
            var control = OrdinaryFileDeployment.control(roster, tls, registry,
                    CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), exchange,
                    Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
            var server = new CoordinatorHttpServer(new InetSocketAddress("localhost", 0), context,
                    null, null, Optional.of(control));
            try {
                server.start();
                var client = telemetryClient(worker, fixture.authority.root());
                var wrong = telemetryClient(fixture.issuerIdentity, fixture.authority.root());
                var uri = URI.create("https://localhost:" + port + WorkerTelemetryWire.PATH);
                var plain = URI.create("http://localhost:" + server.getPort() + WorkerTelemetryWire.PATH);
                var empty = ReportWorkerSoftTelemetryRequest.getDefaultInstance();
                assertThat(postTelemetry(client, plain, empty)).isEqualTo(404);
                assertThat(postTelemetry(client, uri, empty)).isEqualTo(400);
                var first = WorkerSoftTelemetry.newBuilder().setSampleSequence(1)
                        .setMemoryPressure(WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                        .setAvailableMemoryBytes(1L << 30).build();
                service.softSample = first;
                fixture.runtime.start(server.getPort());
                var selector = new org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector(manager,
                        new org.pangrova.scheduler.placement.TaskScheduler(
                                new org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy(),
                                tenant -> Optional.empty()), null, null);
                assertThat(selector.select("tenant").availableMemoryBytes()).isEqualTo(1L << 30);
                var report = ReportWorkerSoftTelemetryRequest.newBuilder()
                        .setExpected(service.listed.getLease().getFence()).setRoute(service.cursor.getRoute())
                        .setAbsoluteDeadline(at(Instant.now().plusSeconds(3)))
                        .setSample(first.toBuilder().setAvailableMemoryBytes(0).setSampleSequence(2)).build();
                assertThat(postTelemetry(wrong, uri, report)).isEqualTo(403);
                var other = report.getExpected().toBuilder()
                        .setIdentity(identity.toBuilder().setIncarnationId("00000000-0000-0000-0000-000000000003"));
                assertThat(postTelemetry(client, uri, report.toBuilder().setExpected(other).build())).isEqualTo(403);
                assertThat(selector.select("tenant").availableMemoryBytes()).isEqualTo(1L << 30);
                assertThat(postTelemetry(client, uri, report)).isEqualTo(204);
                assertThat(service.privateReads).hasValue(0);
                assertThat(service.telemetryChecks).hasValue(2);
                assertThat(service.watches).hasValue(0);
                assertThatThrownBy(() -> selector.select("tenant"))
                        .isInstanceOf(org.pangrova.scheduler.api.exception.NoAvailableWorkerException.class);
                assertThat(postTelemetry(client, uri, report.toBuilder().setSample(first).build())).isEqualTo(403);
                registry.refresh(Instant.now().plusSeconds(4));
                assertThat(manager.getActiveWorkers().get(0).availableMemoryBytes()).isZero();
                service.softSample = first.toBuilder().setSampleSequence(3).build();
                registry.refresh(Instant.now().plusSeconds(4));
                assertThat(selector.select("tenant").availableMemoryBytes()).isEqualTo(1L << 30);
                assertThat(postTelemetry(client, uri, report)).isEqualTo(403);
                assertThat(selector.select("tenant").availableMemoryBytes()).isEqualTo(1L << 30);
            } finally {
                server.stop();
            }
        }
    }

    private static HttpClient telemetryClient(TestTlsAuthority.Identity worker, Path root) {
        return HttpClient.newBuilder().sslContext(org.pangrova.transport.http.tls.PemMutualTls.context(
                worker.certificateChain(), worker.privateKey(), root)).build();
    }

    private static int postTelemetry(HttpClient client, URI uri, ReportWorkerSoftTelemetryRequest report)
            throws Exception {
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3))
                .header(org.pangrova.common.client.constants.ApiVersion.HEADER_NAME,
                        String.valueOf(org.pangrova.common.client.constants.ApiVersion.CURRENT))
                .header("Authorization", "Bearer private-telemetry")
                .header("Content-Type", org.pangrova.protocol.rest.task.TaskStatusWire.MEDIA_TYPE)
                .POST(HttpRequest.BodyPublishers.ofByteArray(report.toByteArray())).build();
        return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    @Test
    void pinnedFileCustodyRequiresCurrentMetaPeerBeforeOriginalTaskLookup() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            var worker = fixture.authority.issue("custody-worker", "localhost", false);
            var leaf = certificate(worker.certificateChain());
            var wrong = certificate(fixture.issuerIdentity.certificateChain());
            fixture.runtime.start(18080);
            var registry = fixture.runtime.workerRegistry();
            var identity = registry.getWorker("worker-a").orElseThrow().registrationIdentity();
            String pin = fingerprint(worker.certificateChain());
            var service = fixture.workers;
            service.expectedPeer = ByteString.copyFrom(HexFormat.of().parseHex(pin));
            service.expectedCaller = fixture.runtime.currentProcessFence();
            var observed = new AtomicReference<String>();
            var exchange = new OrdinaryFileCustodyExchange(id -> {
                observed.set(id);
                return null;
            }, new NativeWriteCommitTracker(), ignored -> { throw new AssertionError("No issued task"); });
            var custody = CoordinatorTaskResource.FileCustody.registered(Map.of(pin, identity), registry,
                    Duration.ofSeconds(30), exchange);
            var payload = TaskFileCustodyRequest.newBuilder().setTaskId("issued-file").build().toByteArray();
            assertThatThrownBy(() -> custody.receive(wrong, new java.io.ByteArrayInputStream(payload)))
                    .isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
            assertThat(service.privateReads).hasValue(0);
            assertThatThrownBy(() -> custody.receive(leaf, new java.io.ByteArrayInputStream(payload)))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(observed.getAndSet(null)).isEqualTo("issued-file");
            assertThat(service.privateReads).hasValue(1);

            service.privateDenial = WorkerUnavailable.Reason.PERMISSION_DENIED;
            assertThatThrownBy(() -> custody.receive(leaf, new java.io.ByteArrayInputStream(payload)))
                    .isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
            service.privateDenial = WorkerUnavailable.Reason.UNAVAILABLE;
            assertThatThrownBy(() -> custody.receive(leaf, new java.io.ByteArrayInputStream(payload)))
                    .isInstanceOf(jakarta.ws.rs.ServiceUnavailableException.class);
            service.privateDenial = null;
            service.changedPeerInventory = true;
            assertThatThrownBy(() -> custody.receive(leaf, new java.io.ByteArrayInputStream(payload)))
                    .isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
            assertThat(service.privateReads).hasValue(4);
            assertThat(observed.get()).isNull();
        }
    }

    private static java.security.cert.X509Certificate certificate(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return (java.security.cert.X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(input);
        }
    }

    @Test
    void existingExecutionRequiresAcknowledgedReadyOrDrainingMembership() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            var runtime = fixture.runtime;
            assertThatThrownBy(() -> runtime.requireExistingExecutionLease(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);
            runtime.start(18080);
            runtime.requireLive();
            runtime.requireExistingExecutionLease(executionBudget());
            var original = runtime.currentProcessFence();
            fixture.coordinator.loseDrainReply = true;
            assertThatThrownBy(runtime::beginDrain).isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThatThrownBy(() -> runtime.requireExistingExecutionLease(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);

            runtime.beginDrain();
            assertThat(fixture.coordinator.drainLookups).hasValue(1);
            assertThat(runtime.currentProcessFence()).isEqualTo(original);
            assertThatThrownBy(runtime::requireLive).isInstanceOf(IllegalStateException.class);
            runtime.requireExistingExecutionLease(executionBudget());
            runtime.shutdown();
            assertThatThrownBy(() -> runtime.requireExistingExecutionLease(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
        }
    }

    @Test
    void startupRenewsWhileInstallingCatalogsAndWaitingForTheFirstWorkerView() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.configureCatalogBaselineInstaller((BaselineObserver) (baseline, policy, maximum) -> {
                int before = fixture.coordinator.renews.get();
                await().atMost(Duration.ofSeconds(2)).until(() -> fixture.coordinator.renews.get() > before);
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                baseline.requireLive();
                return CatalogPublication.UNCHANGED;
            });
            fixture.workers.blockList = new java.util.concurrent.CountDownLatch(1);
            var starter = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var startup = starter.submit(() -> fixture.runtime.start(18080));
                assertThat(fixture.workers.listEntered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                int before = fixture.coordinator.renews.get();
                await().atMost(Duration.ofSeconds(2)).until(() -> fixture.coordinator.renews.get() > before);
                assertThat(fixture.coordinator.events).containsExactly("register", "markReady");
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                fixture.workers.blockList.countDown();
                startup.get(3, java.util.concurrent.TimeUnit.SECONDS);
                await().atMost(Duration.ofSeconds(2)).until(fixture.runtime::readyLeaseLive);
            } finally {
                fixture.workers.blockList.countDown();
                starter.shutdownNow();
                assertThat(starter.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void unresolvedStartupRenewalNeverPublishesReadyAndRollbackResolvesWithoutReplay() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.workers.blockList = new java.util.concurrent.CountDownLatch(1);
            var starter = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var startup = starter.submit(() -> fixture.runtime.start(18080));
                assertThat(fixture.workers.listEntered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                fixture.coordinator.withholdRenewal = true;
                await().atMost(Duration.ofSeconds(2)).until(() -> fixture.coordinator.renewalLookups.get() > 0);
                int renewals = fixture.coordinator.renews.get();
                fixture.workers.blockList.countDown();
                assertThatThrownBy(() -> startup.get(3, java.util.concurrent.TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IllegalStateException.class)
                        .hasRootCauseMessage("Coordinator startup lacks a confirmed live Ready lease");
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                int lookups = fixture.coordinator.renewalLookups.get();
                fixture.coordinator.withholdRenewal = false;
                fixture.runtime.shutdown();
                assertThat(fixture.coordinator.renews).hasValue(renewals);
                assertThat(fixture.coordinator.renewalLookups).hasValue(lookups + 1);
                assertThat(fixture.coordinator.events)
                        .containsExactly("register", "markReady", "beginDrain", "retire");
            } finally {
                fixture.coordinator.withholdRenewal = false;
                fixture.workers.blockList.countDown();
                starter.shutdownNow();
                assertThat(starter.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void leaseOwnerResolvesLostDrainAckBeforeShutdownRetiresTheSameMember() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            fixture.coordinator.loseDrainReply = true;
            assertThatThrownBy(fixture.runtime::beginDrain).isInstanceOf(io.grpc.StatusRuntimeException.class);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            await().atMost(Duration.ofSeconds(3)).until(() -> fixture.coordinator.drainLookups.get() == 1
                    && fixture.runtime.registeredLeaseLive());
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING);
            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.drainLookups).hasValue(1);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
        }
    }

    @Test
    void shutdownSettlesEachLostReplyOnceInsideItsOriginalDeadline() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            fixture.coordinator.loseDrainReply = true;
            fixture.coordinator.requireOriginalShutdownBudget = true;
            fixture.coordinator.loseRetirementReply = true;
            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.drainLookups).hasValue(1);
            assertThat(fixture.coordinator.retirementLookups).hasValue(1);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
            assertThat(fixture.runtime.registeredLeaseLive()).isFalse();
        }
    }

    @Test
    void shutdownCannotClaimRetirementWhenTheOnlyLookupIsUnavailable() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            fixture.coordinator.requireOriginalShutdownBudget = true;
            fixture.coordinator.loseRetirementReply = true;
            fixture.coordinator.withholdRetirement = true;
            assertThatThrownBy(fixture.runtime::shutdown)
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("acknowledgement unavailable");
            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.retirementLookups).hasValue(1);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.runtime.registeredLeaseLive()).isFalse();
        }
    }

    @Test
    void shutdownDoesNotLookUpAnExplicitRetirementDenial() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            fixture.coordinator.denyRetirement = true;
            assertThatThrownBy(fixture.runtime::shutdown)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("membership rejected: PERMISSION_DENIED");
            assertThat(fixture.coordinator.retirementLookups).hasValue(0);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING);
        }
    }

    @Test
    void shutdownChecksOriginalRetirementWhenPermissionStatusCannotProveRejection() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            fixture.coordinator.requireOriginalShutdownBudget = true;
            fixture.coordinator.unavailableRetirement = true;
            assertThatThrownBy(fixture.runtime::shutdown)
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("acknowledgement unavailable");
            fixture.runtime.shutdown();
            assertThat(fixture.coordinator.retirementLookups).hasValue(1);
            assertThat(fixture.coordinator.events)
                    .containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING);
        }
    }

    @Test
    void workerWatchRefreshesTheCutButNeverExtendsTheOriginalWorkerLease() throws Exception {
        try (var fixture = manualWorkerRefresh()) {
            fixture.runtime.start(18080);
            var registry = fixture.runtime.workerRegistry();
            var service = fixture.workers;
            var initial = service.initialDeadline;
            var lease = service.listed.getLease().getCommittedExpiresAt();
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(40)));
            assertThat(service.lists).hasValue(1);
            assertThat(service.watches).hasValue(1);
            assertThat(registry.activeWorkerInfos(initial)).hasSize(1);
            assertThat(registry.activeWorkerInfos(Instant.ofEpochSecond(lease.getEpochSecond(), lease.getNano())))
                    .isEmpty();
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
            registry.refresh(end);
            assertThat(service.watches).hasValue(2);
            // An expired roster must List again even when the SDK still holds a cursor.
            assertThat(registry.activeWorkerInfos(end)).isEmpty();
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            assertThat(service.lists).hasValue(2);
        }
    }

    @Test
    void workerWatchRemovesDrainingWorkersWithoutRelisting() throws Exception {
        try (var fixture = manualWorkerRefresh()) {
            fixture.runtime.start(18080);
            var registry = fixture.runtime.workerRegistry();
            var original = fixture.workers.listed.getLease();
            fixture.workers.change = workerChange(original.toBuilder().setRevision(6)
                    .setLifecycle(WorkerLifecycle.WORKER_DRAINING).build(), false);
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).isEmpty();
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).isEmpty();
            assertThat(fixture.workers.lists).hasValue(1);
            assertThat(fixture.workers.watches).hasValue(2);
        }
    }

    @Test
    void completedWatchKeepsReadyWorkersVisibleDuringSoftTelemetry() throws Exception {
        try (var fixture = manualWorkerRefresh()) {
            fixture.runtime.start(18080);
            var registry = fixture.runtime.workerRegistry();
            fixture.workers.softSample = WorkerSoftTelemetry.newBuilder()
                    .setMemoryPressure(WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW)
                    .setCpuUtilization(0.25).setAvailableMemoryBytes(123456).setSampleSequence(1).build();
            // The poll under test must not spend its observation lifetime on cold host startup.
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            var original = registry.activeWorkerInfos();
            assertThat(original).hasSize(1);
            assertThat(original.get(0).availableMemoryBytes()).isEqualTo(123456);
            var service = fixture.workers;
            service.softSample = null;
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            service.blockTelemetry = new java.util.concurrent.CountDownLatch(1);
            try {
                var refresh = executor.submit(() -> registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5))));
                assertThat(service.telemetryEntered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(service.watches).hasValue(2);
                assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).containsExactly("worker-a");
                assertThat(registry.activeWorkerInfos().get(0).availableMemoryBytes()).isEqualTo(123456);
                assertThat(refresh.isDone()).isFalse();
                service.blockTelemetry.countDown();
                refresh.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).containsExactly("worker-a");
                assertThat(registry.activeWorkerInfos().get(0).availableMemoryBytes()).isZero();
                assertThat(service.lists).hasValue(1);
            } finally {
                service.blockTelemetry.countDown();
                executor.shutdownNow();
            }
        }
    }

    @Test
    void workerTransportFenceAndInvalidCursorRequireAFreshListBeforePlacement() throws Exception {
        try (var fixture = manualWorkerRefresh()) {
            fixture.runtime.start(18080);
            var registry = fixture.runtime.workerRegistry();
            var service = fixture.workers;
            service.change = workerChange(service.listed.getLease(), true);
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).isEmpty();
            assertThat(service.lists).hasValue(1);
            service.requireList = true;
            assertThatThrownBy(() -> registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("resync");
            assertThat(service.lists).hasValue(1);
            assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).isEmpty();
            registry.refresh(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            assertThat(service.lists).hasValue(2);
            assertThat(registry.activeWorkerInfos()).extracting(WorkerInfo::workerId).isEmpty();
        }
    }

    private Fixture manualWorkerRefresh() throws Exception {
        var tuning = new CoordinatorMetaRuntime.Tuning(TUNING.lease(), TUNING.renewal(), Duration.ofMinutes(1),
                TUNING.callBudget(), TUNING.baselineBudget(), TUNING.workerListDeadline(), TUNING.baselineLimits());
        return new Fixture(tuning);
    }

    private static WorkerWatchEvent workerChange(WorkerLease lease, boolean fenced) {
        return WorkerWatchEvent.newBuilder().setPosition(WorkerWatchPosition.newBuilder()
                .setSequence(1).setProducingLog(log(6))).setLease(lease)
                .setRegistrationChanged(false).setTransportFenced(fenced).build();
    }

    @Test
    void unavailableWorkerViewFailsClosedAndRecoversOnlyFromFreshMetaView() throws Exception {
        try (var fixture = new Fixture()) {
            WorkerManager manager = new WorkerManager(20_000, 60_000, fixture.runtime.workerRegistry(), NATIVE);
            fixture.runtime.attachWorkerManager(manager);
            fixture.runtime.start(18080);
            await().atMost(Duration.ofSeconds(2)).until(() -> manager.getActiveWorkers().size() == 1);

            await().atMost(Duration.ofSeconds(2)).until(() -> fixture.workers.watches.get() > 0);
            fixture.workers.unavailable = true;
            await().atMost(Duration.ofSeconds(2)).until(() -> fixture.workers.deniedLists.get() > 0
                    && manager.getActiveWorkers().isEmpty());
            await().atMost(Duration.ofSeconds(1)).untilAsserted(() ->
                    assertThat(fixture.runtime.readyLeaseLive()).isTrue());

            fixture.workers.includeWorker = false;
            fixture.workers.unavailable = false;
            await().atMost(Duration.ofSeconds(2)).until(() -> fixture.workers.emptyLists.get() > 0
                    && manager.getActiveWorkers().isEmpty());
            fixture.workers.includeWorker = true;
            await().atMost(Duration.ofSeconds(2)).until(() -> manager.getActiveWorkers().size() == 1);

            // The current List and its telemetry must physically exit before channel shutdown.
            fixture.workers.blockList = new java.util.concurrent.CountDownLatch(1);
            fixture.workers.requireList = true;
            var closer = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                assertThat(fixture.workers.listEntered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var shutdown = closer.submit(fixture.runtime::shutdown);
                assertThatThrownBy(() -> shutdown.get(100, java.util.concurrent.TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                fixture.workers.blockList.countDown();
                shutdown.get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertThat(fixture.coordinator.current.getLifecycle())
                        .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
            } finally {
                fixture.workers.blockList.countDown();
                closer.shutdownNow();
                assertThat(closer.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void metaTaskSelectionEmitterDerivesExactSealAndFailsClosedWithoutRegistrar() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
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
                    }, null);
            emitter.emit(request, worker);
            assertThat(calls).hasValue(1);
            assertThat(emitted[0]).isEqualTo(expected);
            assertThat(emitted[0].getCanonicalRequestChecksum().getDigest())
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest())
                            .getCanonicalRequestChecksum().getDigest());

            var failed = new CoordinatorMetaTaskSelectionEmitter(() -> fixture.runtime, null, null);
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
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var harness = OriginalTaskHarness.create(fixture.runtime);
            var emitter = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    harness.location, harness.accessor, harness.tasks, harness.writes, id -> null, temporary);
            var registrar = new CoordinatorMetaOriginalSourceTaskRegistrar(
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            var seal = CanonicalTaskAdmissionSeals.create(harness.request.taskRequest());
            // The production emitter cannot register or send this task without its accepted statement.
            assertThatThrownBy(() -> emitter.emit(harness.request, harness.worker))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("original foreground admission");
            assertThat(fixture.sourceAuthority.registrations).hasValue(0);
            assertThat(harness.accessor.puts).hasValue(0);
            registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker);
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

            registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker);
            assertThat(fixture.sourceAuthority.registrations).hasValue(2);
            assertThat(fixture.sourceAuthority.last).isEqualTo(first);
            assertThat(harness.accessor.puts).hasValue(2);
            assertThat(harness.accessor.reusedHeads).hasValue(2);
        }
    }

    @Test
    void productionRegistrarFailsClosedOnMismatchUnavailableDeniedAndMissingRoute() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var harness = OriginalTaskHarness.create(fixture.runtime);
            var emitter = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> fixture.runtime,
                    harness.location, harness.accessor, harness.tasks, harness.writes, id -> null, temporary);
            var registrar = new CoordinatorMetaOriginalSourceTaskRegistrar(
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            var seal = CanonicalTaskAdmissionSeals.create(harness.request.taskRequest());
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
            assertThatThrownBy(() -> registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, tooWide))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("registration inputs");
            assertThat(harness.accessor.puts).hasValue(0);
            assertThat(harness.accessor.verifiedHeads).hasValue(0);
            assertThat(fixture.sourceAuthority.registrations).hasValue(0);

            fixture.sourceAuthority.denied = true;
            assertThatThrownBy(() -> registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("denied or unavailable");
            fixture.sourceAuthority.denied = false;
            fixture.sourceAuthority.unavailable = true;
            assertThatThrownBy(() -> registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("denied or unavailable");
            fixture.sourceAuthority.unavailable = false;
            assertThat(fixture.sourceAuthority.registrations).hasValue(2);

            var isolatedTasks = new CoordinatorTaskTracker();
            isolatedTasks.registerTask(harness.executionId, harness.taskId);
            isolatedTasks.registerTaskRequest(harness.taskId, harness.request);
            var missingRoute = new CoordinatorMetaOriginalSourceTaskRegistrar(
                    null, null, isolatedTasks, new NativeWriteCommitTracker());
            assertThatThrownBy(() -> missingRoute.ensureOriginalTaskSelection(
                    fixture.runtime, harness.request, seal, harness.worker))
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
            bootstrap.configureMetaDeployment(fixture.selected);
            assertThatThrownBy(() -> bootstrap.configureMetaSourceFrameProvider(
                    OriginalTaskHarness.location(), OriginalTaskHarness.foreignProvider()))
                    .isInstanceOf(IllegalArgumentException.class);
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), provider);
            bootstrap.configureMetaQueryJournalProvider(OriginalTaskHarness.location(), provider);
            assertThatThrownBy(() -> bootstrap.configureMetaSourceFrameProvider(
                    OriginalTaskHarness.location(), provider))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(provider.closes).hasValue(0);
            provider.closeFailure = new IllegalStateException("shared owner still closing");
            try {
                assertThatThrownBy(bootstrap::shutdown).isSameAs(provider.closeFailure);
                assertThatThrownBy(bootstrap::start).hasMessageContaining("one-shot");
            } finally {
                provider.closeFailure = null;
                bootstrap.shutdown();
            }
            bootstrap.shutdown();
            assertThat(provider.closes).hasValue(2);
        }
    }

    @Test
    void productionRegistrarRejectsMissingSourceGenerationBeforeAnyUpload() throws Exception {
        requireInvalidParentRejectedBeforeUpload(0, true, "V2", "Invalid accepted source snapshot");
    }

    @Test
    void productionRegistrarRejectsMismatchedManifestBeforeAnyUpload() throws Exception {
        requireInvalidParentRejectedBeforeUpload(1, false, "V2", "manifest path differs");
    }

    @Test
    void productionRegistrarRejectsV1NamingBeforeAnyUpload() throws Exception {
        requireInvalidParentRejectedBeforeUpload(1, true, "V1", "requires V2 naming");
    }

    private void requireInvalidParentRejectedBeforeUpload(long generation, boolean matchingManifest,
            String namingScheme, String reason) throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var harness = new OriginalTaskHarness(fixture.runtime, 1, generation, matchingManifest, namingScheme);
            var registrar = new CoordinatorMetaOriginalSourceTaskRegistrar(
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            var seal = CanonicalTaskAdmissionSeals.create(harness.request.taskRequest());
            assertThatThrownBy(() -> registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(reason);
            assertThat(harness.accessor.puts).hasValue(0);
            assertThat(harness.accessor.verifiedHeads).hasValue(0);
            assertThat(fixture.sourceAuthority.registrations).hasValue(0);
        }
    }

    @Test
    void productionRegistrarRejects257PartitionsBeforeUploadingEitherFrame() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var harness = new OriginalTaskHarness(fixture.runtime, 257);
            var registrar = new CoordinatorMetaOriginalSourceTaskRegistrar(
                    harness.location, harness.accessor, harness.tasks, harness.writes);
            var seal = CanonicalTaskAdmissionSeals.create(harness.request.taskRequest());
            assertThatThrownBy(() -> registrar.ensureOriginalTaskSelection(fixture.runtime, harness.request, seal, harness.worker))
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
            this(runtime, partitionCount, 1, true, "V2");
        }

        private OriginalTaskHarness(CoordinatorMetaRuntime runtime, int partitionCount, long generation,
                boolean matchingManifest, String namingScheme) throws Exception {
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
            String membershipId = "11".repeat(32);
            var snapshot = AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog)
                    .setTableId("records-id").setTableGeneration(generation).setAcceptedOriginCatalogRevision(1)
                    .setMembershipId(membershipId).setNamingScheme(namingScheme).setSizeBytes(payload.size())
                    .setManifestRelativePath("_pangrova/prepared/"
                            + (matchingManifest ? membershipId : "22".repeat(32)) + ".manifest")
                    .setManifestSha256(ProtocolChecksums.sha256(payload))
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

    static final class FrameObjectProvider implements ObjectStoreAccessorProvider {
        final AtomicInteger closes = new AtomicInteger();
        volatile IllegalStateException closeFailure;
        final StorageType storage;
        final ObjectLocation externalLocation;
        final AtomicInteger puts = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();
        final AtomicReference<Runnable> beforeNextPut = new AtomicReference<>();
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
                            var pause = beforeNextPut.getAndSet(null);
                            if (pause != null) pause.run();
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
                            reads.incrementAndGet();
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
        @Override public void close() {
            closes.incrementAndGet();
            if (closeFailure != null) throw closeFailure;
        }
    }

    private static final class SourceAuthorityTaskService
            extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger registrations = new AtomicInteger();
        final AtomicInteger fileCalls = new AtomicInteger();
        final AtomicReference<Runnable> beforeFileReply = new AtomicReference<>();
        final AtomicInteger fileLookups = new AtomicInteger();
        volatile SourceAuthorityMutationRequest lostFileMutation;
        volatile ByteString stageOriginal;
        volatile org.pangrova.protocol.meta.v1.StageImportPoll stagePoll;
        volatile boolean stageCancelled;
        volatile org.pangrova.protocol.meta.v1.StageImportHead stageHead;
        volatile Instant stageSeal;
        volatile long stageRevision = 7;
        volatile long stageBase = 7;
        volatile org.pangrova.protocol.meta.v1.StageImportTarget stageTarget;
        volatile ResolveSourceAuthorityRequest lastFileLookup;
        volatile SourceAuthorityMutationReceipt lostFileReceipt;
        volatile boolean loseProfileDropReply;
        volatile boolean withholdFileReceipt;
        volatile boolean denyFileMutation;
        volatile RegisterOriginalSourceTaskRequest last;
        volatile boolean denied;
        volatile boolean unavailable;

        volatile ByteString catalogLeaf = ByteString.EMPTY;
        volatile ByteString definitionLeaf = ByteString.EMPTY;

        @Override
        public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            boolean writer = "catalog-config-provider".equals(CLIENT_LEAF.get()) && !catalogLeaf.isEmpty()
                    && request.getExpectedRole() == org.pangrova.protocol.meta.v1.RootEnrollmentRole
                            .ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER;
            boolean issuer = "authentication-issuer".equals(CLIENT_LEAF.get())
                    && request.getExpectedRole() == org.pangrova.protocol.meta.v1.RootEnrollmentRole
                            .ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER;
            boolean definitions = "semantic-definition-provider".equals(CLIENT_LEAF.get()) && !definitionLeaf.isEmpty()
                    && request.getExpectedRole() == org.pangrova.protocol.meta.v1.RootEnrollmentRole
                            .ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER;
            if (!writer && !issuer && !definitions) {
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
                            .setObservedAt(at(now.minusMillis(10)))
                            .setExpiresAt(writer || definitions ? at(java.util.Collections.min(List.of(
                                    org.pangrova.metastore.client.codec.MetaWireCodec.decodeInstant(
                                            request.getAbsoluteDeadline()), now.plusSeconds(4))))
                                    : at(now.plusSeconds(2)))
                            .setRole(request.getExpectedRole())
                            .setCertificateSha256(definitions ? definitionLeaf : writer ? catalogLeaf : ByteString.copyFrom(
                                    HexFormat.of().parseHex("11".repeat(32))))
                            .setEnrollmentRevision(7)
                            .setEnrollmentSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("22".repeat(32))))
                            .setPermanentProcessSha256(ByteString.copyFrom(
                                    HexFormat.of().parseHex("33".repeat(32)))).build()).build());
            out.onCompleted();
        }

        volatile ReadSemanticViewRequest lastSemantic;
        volatile java.util.function.Consumer<SemanticViewObservation.Builder> semanticResult;
        volatile boolean denySemantic;

        @Override
        public void readSemanticView(ReadSemanticViewRequest request,
                StreamObserver<ReadSemanticViewResponse> out) {
            lastSemantic = request;
            var response = ReadSemanticViewResponse.newBuilder();
            if (denySemantic) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
            } else {
                var row = SemanticViewObservation.newBuilder().setRoute(request.getRoute()).setApplied(log(101))
                        .setObservedAt(at(Instant.now().minusMillis(1)))
                        .setObservationExpiresAt(request.getAbsoluteDeadline())
                        .setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                        .setCatalog(request.getCatalog()).setSchema(request.getSchema())
                        .setAuthorizationRevision(request.getExpectedAuthorizationRevision());
                semanticResult.accept(row);
                response.setObservation(row);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        volatile ReadManagedIcebergCatalogRequest namespaceRequest;
        volatile List<String> visibleSchemas = List.of("mixed", "raw");
        volatile Runnable beforeNamespaceReply = () -> {};
        volatile SourceAuthorityUnavailable.Reason namespaceFailure;

        @Override
        public void readManagedIcebergCatalog(ReadManagedIcebergCatalogRequest request,
                StreamObserver<ReadManagedIcebergCatalogResponse> out) {
            namespaceRequest = request;
            beforeNamespaceReply.run();
            var response = ReadManagedIcebergCatalogResponse.newBuilder();
            if (namespaceFailure != null) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(namespaceFailure));
            } else {
                var now = Instant.now().minusMillis(10);
                var projection = ManagedIcebergNamespaceNames.newBuilder()
                        .setAuthorizationRevision(catalogAclRevision).addAllNames(visibleSchemas);
                var observation = ManagedIcebergCatalogObservation.newBuilder()
                        .setRoute(request.getRoute()).setApplied(log(101))
                        .setObservedAt(at(now)).setObservationExpiresAt(at(now.plusSeconds(2)))
                        .setCatalog("lake").setCatalogIncarnation("catalog-inc").setCatalogRevision(7)
                        .setPresent(true);
                if (request.hasVisibleTables()) {
                    observation.setVisibleTables(ManagedIcebergTableNames.newBuilder()
                            .setNamespace(request.getVisibleTables().getNamespace())
                            .setAuthorizationRevision(catalogAclRevision).addNames("events").addNames("orders"));
                } else {
                    observation.setVisibleNamespaces(projection);
                }
                response.setObservation(observation);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        volatile boolean selectedSchemaAuthorized;
        volatile List<SourceCatalogAclGrant> catalogAclGrants = List.of();
        volatile SourceCatalogAclCatalog catalogAclCatalog = SourceCatalogAclCatalog.newBuilder()
                .setCatalogName("lake").setCatalogIncarnation("catalog-inc")
                .setDescriptorRevision(7).setDescriptorSha256(ByteString.copyFrom(new byte[32]))
                .setProvider("lance").setCatalogType("CONNECTOR").setCatalogState("ACTIVE")
                .setDeploymentUse("SERVING").addAllowedTenants("tenant-a").build();
        volatile String catalogAclTenant = "tenant-a";
        volatile List<String> allowedCatalogs = List.of("lake");
        volatile String catalogAclPrincipal = "alice";
        volatile boolean catalogAclUnavailable;
        volatile SourceAuthorityUnavailable.Reason catalogAclUnavailableReason =
                SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
        volatile long catalogAclRevision = 1;
        volatile ReadSourceCatalogAclRequest lastCatalogAcl;
        final AtomicInteger aclReads = new AtomicInteger();
        volatile Duration aclLifetime = Duration.ofSeconds(4);
        volatile Instant aclExpiresAt;
        volatile java.util.function.Consumer<Runnable> deliverAcl = Runnable::run;
        volatile boolean externalStage;
        volatile boolean unavailableFileReads;

        @Override
        public void readSourceCatalogAcl(ReadSourceCatalogAclRequest request,
                StreamObserver<ReadSourceCatalogAclResponse> out) {
            aclReads.incrementAndGet();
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
            aclExpiresAt = now.plus(aclLifetime);
            if (request.getMembershipOnly() && request.getResolveTenantFromPrincipal()) {
                var membership = SourceTenantMembershipObservation.newBuilder()
                        .setRoute(request.getRoute()).setApplied(log(100))
                        .setObservedAt(at(now)).setObservationExpiresAt(at(aclExpiresAt))
                        .setAuthorizationRevision(catalogAclRevision)
                        .setPrincipal(request.getPrincipal()).setTenant(requestTenant)
                        .setMaxConcurrentQueries(2).setMaxQueuedQueries(4)
                        .setMaxDailyQueryCount(100).setMaxDailyScanBytes(1024);
                var reply = ReadSourceCatalogAclResponse.newBuilder().setMembership(membership).build();
                deliverAcl.accept(() -> {
                    out.onNext(reply);
                    out.onCompleted();
                });
                return;
            }
            var observation = SourceCatalogAclObservation.newBuilder()
                    .setRoute(request.getRoute()).setApplied(log(100))
                    .setObservedAt(at(now)).setObservationExpiresAt(at(aclExpiresAt))
                    .setAuthorizationRevision(catalogAclRevision)
                    .setTenant(requestTenant).setPrincipal(request.getPrincipal())
                    .setTenantActive(true).addAllAllowedCatalogs(allowedCatalogs)
                    .addAllowedSchemas("mixed").addAllowedSchemas("raw")
                    .setMembershipRole("member").addDirectRoles("reader")
                    .addRoleGrants(SourceCatalogAclRole.newBuilder().setRole("reader")
                            .addAllGrants(catalogAclGrants))
                    .addCatalogs(catalogAclCatalog)
                    .setChecked(checked).setAuthorized(checked && selectedSchemaAuthorized);
            var response = ReadSourceCatalogAclResponse.newBuilder().setObservation(observation).build();
            deliverAcl.accept(() -> {
                out.onNext(response);
                out.onCompleted();
            });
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
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            if (denyFileMutation) {
                enterFileReply();
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(7);
            if (request.hasStageImport()) {
                var envelope = request.getStageImport();
                var body = envelope.getCanonicalOriginalBody();
                var data = body.asReadOnlyByteBuffer().position(40);
                for (int n = 0; n < 2; n++) {
                    int size = Short.toUnsignedInt(data.getShort());
                    data.position(data.position() + size);
                }
                long expected = data.getLong();
                int originalSize = Short.toUnsignedInt(data.getShort());
                if (envelope.getKind() != 64 || stageOriginal == null
                        || !body.substring(data.position(), data.position() + originalSize).equals(stageOriginal)) {
                    out.onError(io.grpc.Status.INVALID_ARGUMENT.asRuntimeException());
                    return;
                }
                data.position(data.position() + originalSize);
                if (expected != 0 && (expected & Long.MAX_VALUE) != stageRevision) {
                    out.onError(io.grpc.Status.ABORTED.asRuntimeException());
                    return;
                }
                var hash = Sha256Digests.sha256();
                hash.update("PANGROVA-STAGE-IMPORT-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                receipt.setStageImportSha256(ByteString.copyFrom(hash.digest(body.toByteArray())));
                enterFileReply();
                if (expected == 0) {
                    lostFileMutation = request;
                    lostFileReceipt = receipt.build();
                    out.onError(io.grpc.Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
                if (expected < 0) {
                    if (data.getLong() != 11) {
                        out.onError(io.grpc.Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    int action = data.get();
                    if (action == 1 && data.getShort() == 0 && data.getShort() == 2
                            && data.getShort() == 0x7631 && data.getShort() == 0 && data.getLong() == 9) {
                        stageHead = org.pangrova.protocol.meta.v1.StageImportHead.newBuilder()
                                .setImmutableVersion("v1").setSizeBytes(9).build();
                    } else if (action == 3 && stageHead != null) {
                        stageSeal = Instant.now().minusMillis(100);
                    } else {
                        out.onError(io.grpc.Status.INVALID_ARGUMENT.asRuntimeException());
                        return;
                    }
                } else {
                    stageCancelled = true;
                }
                receipt.setAppliedRevision(++stageRevision);
            } else if (request.hasFileSpace()) {
                receipt.setFileSpace(org.pangrova.protocol.meta.v1.SourceFileSpaceOutcome.newBuilder()
                        .setAction(1).setChanged(true).setSpace(fileSpaceObservation()));
            } else if (request.hasStorageProfile()) {
                receipt.setStorageProfile(org.pangrova.protocol.meta.v1.SourceStorageProfileOutcome.newBuilder()
                        .setAction(loseProfileDropReply ? 2 : 1).setChanged(true).setProfile(profileObservation()));
            }
            if (request.hasFileSpace() || request.hasStorageProfile()) {
                enterFileReply();
                if (loseProfileDropReply && request.hasStorageProfile()) {
                    lostFileMutation = request;
                    lostFileReceipt = receipt.build();
                    out.onError(io.grpc.Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
            }
            out.onNext(org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse.newBuilder()
                    .setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            fileLookups.incrementAndGet();
            lastFileLookup = request;
            var response = ResolveSourceAuthorityResponse.newBuilder();
            if (!request.getOriginal().equals(lostFileMutation) || withholdFileReceipt) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
            } else {
                response.setReceipt(lostFileReceipt);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readFileRegistry(org.pangrova.protocol.meta.v1.ReadFileRegistryRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ReadFileRegistryResponse> out) {
            if (unavailableFileReads) {
                enterFileReply();
                out.onError(io.grpc.Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var response = org.pangrova.protocol.meta.v1.ReadFileRegistryResponse.newBuilder()
                    .setRoute(request.getRoute());
            var cut = org.pangrova.protocol.meta.v1.FileRegistryCut.newBuilder()
                    .setApplied(log(100)).setObservedAt(at(Instant.now().minusMillis(10)));
            if (request.hasStageWork() && request.getStageWork().hasTarget()) {
                var target = request.getStageWork().getTarget();
                stageTarget = target;
                if (target.getAuthorizationRevision() != catalogAclRevision) {
                    response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                            .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
                } else {
                    response.setStageBase(org.pangrova.protocol.meta.v1.StageImportBase.newBuilder()
                            .setCut(cut).setTarget(target).setCurrentVersion(stageBase));
                }
            } else if (request.hasStageWork() && request.getStageWork().hasPoll()) {
                stagePoll = request.getStageWork().getPoll();
                var queue = org.pangrova.protocol.meta.v1.StageImportQueue.newBuilder().setCut(cut);
                if (lostFileReceipt != null && stageOriginal != null) queue.addImportId(stageOriginal.substring(1, 17));
                response.setStageQueue(queue);
            } else if ((request.hasStageImport() || request.getStageWork().hasOwned())
                    && stageOriginal != null && lostFileReceipt != null) {
                var stage = org.pangrova.protocol.meta.v1.StageImportObservation.newBuilder()
                        .setCut(cut).setCanonicalSubmission(stageOriginal).setRevision(stageRevision)
                        .setCancelRequested(stageCancelled);
                if (stageSeal != null) stage.setSealedAt(at(stageSeal));
                if (request.getStageWork().getOwned().getDiscoveryOnly()) {
                    stage.setDiscoveryCount(stageHead == null ? 0 : 1);
                } else {
                    if (stageHead != null) stage.addDiscovered(stageHead);
                    if (request.getStageWork().hasOwned()) {
                        stage.setCopies(org.pangrova.protocol.meta.v1.StageImportCopies.getDefaultInstance());
                    }
                }
                response.setStageImport(stage);
            } else if (request.hasListFileSpaces()) {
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
            enterFileReply();
            out.onNext(response.build());
            out.onCompleted();
        }

        private void enterFileReply() {
            fileCalls.incrementAndGet();
            Runnable pending = beforeFileReply.getAndSet(null);
            if (pending != null) pending.run();
        }

        private org.pangrova.protocol.meta.v1.FileRegistryFileSpace fileSpaceObservation() {
            Instant created = Instant.ofEpochSecond(1_700_000_000L);
            return org.pangrova.protocol.meta.v1.FileRegistryFileSpace.newBuilder()
                    .setFileSpaceId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                            .putLong(SOURCE_FILE_SPACE_ID.getMostSignificantBits())
                            .putLong(SOURCE_FILE_SPACE_ID.getLeastSignificantBits()).array()))
                    .setSpaceType(2).setCatalog("lake").setSchema("raw").setName("events")
                    .setExternal(externalStage).setStorageProfile(externalStage ? "media" : "")
                    .setLocation(externalStage ? "s3://bucket/prefix/events" : "")
                    .setManagedRoot(externalStage ? "" : "managed/stages/" + SOURCE_FILE_SPACE_ID)
                    .setDirectoryEnabled(true)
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
        private final Map<String, String> roles;

        LeafInterceptor(Map<String, String> roles) {
            this.roles = roles;
        }

        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
                Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            String label = "";
            SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            try {
                Certificate peer = session == null ? null : session.getPeerCertificates()[0];
                if (peer != null) {
                    label = roles.getOrDefault(Sha256Digests.sha256Hex(peer.getEncoded()), "invalid");
                }
            } catch (java.security.cert.CertificateEncodingException | javax.net.ssl.SSLPeerUnverifiedException ignored) {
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
    void metaSecurityRequiresTenantIsolationAndRealAuthenticationBeforeStartup() {
        var disabled = CoordinatorBootstrapConfig.withDefaults("no-tenancy", 0);
        assertThatThrownBy(() -> SecurityBootstrap.meta(disabled, () -> null))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("tenant isolation");
        for (var authentication : List.of(CoordinatorBootstrapConfig.SecurityConfig.noop(),
                CoordinatorBootstrapConfig.SecurityConfig.internalRequestsOnly("internal"))) {
            var config = new CoordinatorBootstrapConfig(disabled.core(),
                    new CoordinatorBootstrapConfig.FeatureFlags(false, true, false,
                            false, false, true, false),
                    disabled.query(), disabled.transport(), disabled.workerHealth(), authentication, null);
            assertThatThrownBy(() -> SecurityBootstrap.meta(config, () -> null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("non-NOOP");
        }
    }

    @Test
    void signedMetaSecurityUsesOneLiveCatalogCutAndRefusesUnprovenPolicies() throws Exception {
        try (var issuer = new SignedOidcIssuer();
                var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            var config = PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                    "tenant.enabled", "true", "security.enabled", "true",
                    "security.auth.type", "OAUTH2", "security.auth.properties.issuer-uri", issuer.uri(),
                    "security.auth.properties.audience", "pangrova")));
            var selected = new AtomicReference<CoordinatorMetaRuntime>();
            var security = SecurityBootstrap.meta(config, selected::get);
            try {
                security.start();
                var manager = security.authenticationManager();
                try (var bad = new AuthenticationRequest(null, null, issuer.token("other", true),
                        null, Map.of(), "127.0.0.1")) {
                    assertThat(manager.authenticateForeground(bad).proof()).isEmpty();
                }
                var authenticated = authenticateMetaSession(manager, issuer);
                var user = authenticated.identity();
                assertThat(user.principal()).isEqualTo("alice");
                var operation = new ForegroundSqlSessionRequest("tenant-a", "alice", SessionOperation.OPEN,
                        Sha256Digests.sha256Hex("open".getBytes(StandardCharsets.UTF_8)));
                authenticated.bindSessionRequest(operation);
                assertThat(manager.requireIssuedForegroundSessionProof(authenticated, operation)).isEqualTo(user);
                var other = new ForegroundSqlSessionRequest("tenant-b", "alice", SessionOperation.OPEN,
                        operation.parsedRequestSha256());
                assertThatThrownBy(() -> manager.requireIssuedForegroundSessionProof(authenticated, other))
                        .isInstanceOf(SecurityException.class);
                var checks = security.accessControl();
                assertThatThrownBy(() -> checks.checkCanAccessCatalog(user, "lake"))
                        .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
                selected.set(fixture.runtime);
                fixture.runtime.start(18080);
                verifyMetaCatalogPrivileges(fixture, security, user);
                security.shutdown();
                assertThatThrownBy(() -> manager.requireIssuedForegroundSessionProof(authenticated, operation))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(security::metaCatalogAuthority).isInstanceOf(IllegalStateException.class);
            } finally {
                security.shutdown();
            }
        }
    }

    private static org.pangrova.security.api.authentication.ForegroundAuthenticationProof authenticateMetaSession(
            AuthenticationManager manager, SignedOidcIssuer issuer) throws Exception {
        try (var request = new AuthenticationRequest(null, null, issuer.token("pangrova", true),
                null, Map.of(), "127.0.0.1")) {
            return manager.authenticateForeground(request).proof().orElseThrow();
        }
    }

    private static void verifyMetaCatalogPrivileges(Fixture fixture, SecurityBootstrap security, UserIdentity user) {
        var checks = security.accessControl();
        var source = fixture.sourceAuthority;
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        source.catalogAclGrants = List.of(
                catalogGrant(1, "SELECT", "CATALOG", "lake", null, null, now),
                catalogGrant(2, "SHOW_COLUMNS", "TABLE", "lake", "raw", "events", now));
        // An empty descriptor digest cannot be authorized, even with the exact catalog grant.
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(user, "lake"))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class)
                .hasCauseInstanceOf(io.grpc.StatusRuntimeException.class);
        source.catalogAclCatalog = source.catalogAclCatalog.toBuilder()
                .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("aa".repeat(32)))).build();
        source.selectedSchemaAuthorized = true;
        int before = source.aclReads.get();
        checks.checkCanAccessCatalog(user, "lake");
        assertThat(source.aclReads.get()).isEqualTo(before + 1);
        assertThat(source.lastCatalogAcl.getResolveTenantFromPrincipal()).isTrue();
        assertThat(source.lastCatalogAcl.getCatalog()).isEqualTo("lake");
        assertThat(source.lastCatalogAcl.getPrivilege())
                .isEqualTo(SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SELECT);
        assertThat(source.lastCatalogAcl.hasFileCheck()).isFalse();
        assertThat(source.lastCatalogAcl.getTenant()).isEmpty();
        var access = security.metaCatalogAuthority().read("tenant-a", "alice");
        assertThat(access.visibleCatalogNames()).containsExactly("lake");
        assertThat(source.lastCatalogAcl.getResolveTenantFromPrincipal()).isFalse();
        assertThat(source.lastCatalogAcl.getTenant()).isEqualTo("tenant-a");
        assertThatThrownBy(() -> checks.checkCanShowColumns(user, "lake", "raw", "*"))
                .isInstanceOf(AuthorizationDeniedException.class);
        checks.checkCanShowColumns(user, "lake", "raw", "events");
        assertThat(source.lastCatalogAcl.getSchema()).isEqualTo("raw");
        assertThat(source.lastCatalogAcl.getTable()).isEqualTo("events");
        checks.checkCanReferenceSource(user, "tenant-a", "lake", "raw", "events");
        assertThat(source.lastCatalogAcl.getTable()).isEqualTo("events");
        assertThat(source.lastCatalogAcl.getPrivilege())
                .isEqualTo(SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SELECT);
        assertThatThrownBy(() -> checks.checkCanSelectFromTable(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanReferenceSource(user, "tenant-a", "lake", "raw", "*"))
                .isInstanceOf(AuthorizationDeniedException.class);
        source.selectedSchemaAuthorized = false;
        assertThatThrownBy(() -> checks.checkCanReferenceSource(user, "tenant-a", "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanShowColumns(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanShowColumns(user, "lake", "raw", "other"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanShowTables(user, "lake", "raw"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(null, "lake"))
                .isInstanceOf(AccessDeniedException.class);
        var foreign = new UserIdentity("alice", user.groups(), Map.of("tenant_id", "tenant-b"), Instant.now());
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(foreign, "lake"))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanSelectFromTable(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanReadTableMetadata(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.getRowFilter(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.getColumnMasks(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanInsertIntoTable(user, "lake", "raw", "events"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> checks.checkCanCreateCatalog(user, "lake"))
                .isInstanceOf(AuthorizationDeniedException.class);
        source.catalogAclGrants = List.of();
        source.catalogAclRevision++;
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(user, "lake"))
                .isInstanceOf(AuthorizationDeniedException.class);
        source.catalogAclUnavailable = true;
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(user, "lake"))
                .isInstanceOf(AccessDeniedException.class);
        source.catalogAclUnavailableReason = SourceAuthorityUnavailable.Reason.UNAVAILABLE;
        assertThatThrownBy(() -> checks.checkCanAccessCatalog(user, "lake"))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
        fixture.runtime.beginDrain();
        assertThatThrownBy(access::visibleCatalogNames)
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
    }

    @Test
    void metaCatalogAclAuthorityDrivesShowMetadataAndFailsClosedWithoutLocalFallback() throws Exception {
        // A renewal suspends local readiness. Exercise the ACL decisions on the production lease cadence.
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            try (var cache = new org.pangrova.metadata.cache.TieredMetadataCache()) {
                var projection = new MetaCatalogDeploymentProjection();
                var registry = inventoryRegistry(projection);
                registry.initialize();
                try {
                    fixture.runtime.start(18080);
                    var authority = new CoordinatorMetaCatalogAuthority(fixture.runtime);
                    var executor = new org.pangrova.coordinator.query.statement.ShowDescribeExecutor(
                            registry, authority, projection);
                    var installed = projection.getCatalogDescriptor("lake").orElseThrow();
                    var originalDigest = CatalogInstallationFixtures.inventoryDigest(installed);
                    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                    fixture.sourceAuthority.catalogAclCatalog = SourceCatalogAclCatalog.newBuilder()
                            .setCatalogName("lake").setCatalogIncarnation("catalog-inc")
                            .setDescriptorRevision(7)
                            .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex(originalDigest)))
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

                    var originalCatalog = fixture.sourceAuthority.catalogAclCatalog;
                    fixture.sourceAuthority.catalogAclCatalog = originalCatalog.toBuilder()
                            .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("bb".repeat(32))))
                            .build();
                    assertThatThrownBy(() -> executor.describeCatalog("lake", session))
                            .isInstanceOf(CatalogBackendException.class);
                    assertThatThrownBy(() -> executor.executeShowCatalogs(session))
                            .isInstanceOf(CatalogBackendException.class);
                    assertThatThrownBy(() -> executor.executeShowSchemas(
                            new org.pangrova.parser.api.ast.ShowSchemasStatement("lake"), session))
                            .isInstanceOf(CatalogBackendException.class);
                    fixture.sourceAuthority.catalogAclCatalog = originalCatalog;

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

    @Test
    void metaRestMetadataReadRequiresCurrentTenantDeploymentAndBaseSelect() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var projection = schemaProjection(source, "hadoop");
            var descriptor = projection.getCatalogDescriptor("lake").orElseThrow();
            var authority = new CoordinatorMetaCatalogAuthority(fixture.runtime);
            var access = new CoordinatorMetaAccessControl(authority,
                    java.util.Optional.of(new MetaIcebergPlanningRead(projection, null)));
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            source.catalogAclRevision = 21;
            source.catalogAclGrants = List.of(
                    catalogGrant(1, "SELECT", "CATALOG", "lake", null, null, now),
                    catalogGrant(2, "SELECT", "SCHEMA", "lake", "raw", null, now),
                    catalogGrant(3, "SELECT", "TABLE", "lake", "raw", "events", now),
                    catalogGrant(4, "SHOW_COLUMNS", "TABLE", "lake", "raw", "events", now));
            var identity = new org.pangrova.connector.api.metadata.table.TableIdentity(
                    "ICEBERG", UUID.randomUUID().toString(), "s3://bucket/orders", "fp");

            access.requireMetadataRead(user, "tenant-a", descriptor, null, null, null);
            access.requireMetadataRead(user, "tenant-a", descriptor, "raw", null, null);
            access.requireMetadataRead(user, "tenant-a", descriptor, "raw", "events", null);
            access.requireMetadataRead(user, "tenant-a", descriptor, "raw", "events", identity);

            assertThatThrownBy(() -> access.requireMetadataRead(
                    user, "tenant-b", descriptor, "raw", "events", identity))
                    .isInstanceOf(AccessDeniedException.class);
            var foreign = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-b"), Instant.EPOCH);
            assertThatThrownBy(() -> access.requireMetadataRead(
                    foreign, "tenant-a", descriptor, "raw", "events", identity))
                    .isInstanceOf(AccessDeniedException.class);

            source.catalogAclGrants = List.of(
                    catalogGrant(4, "SHOW_COLUMNS", "TABLE", "lake", "raw", "events", now));
            source.catalogAclRevision++;
            assertThatThrownBy(() -> access.requireMetadataRead(
                    user, "tenant-a", descriptor, "raw", "events", null))
                    .isInstanceOf(AuthorizationDeniedException.class);

            source.catalogAclGrants = List.of();
            source.catalogAclRevision++;
            assertThatThrownBy(() -> access.requireMetadataRead(
                    user, "tenant-a", descriptor, "raw", "events", null))
                    .isInstanceOf(AuthorizationDeniedException.class);

            source.catalogAclGrants = List.of(catalogGrant(1, "SELECT", "CATALOG", "lake", null, null, now));
            source.catalogAclRevision++;
            var stale = new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                    descriptor.name(), descriptor.type(), descriptor.provider(), descriptor.state(),
                    descriptor.properties(), descriptor.comment(), descriptor.allowedTenants(),
                    descriptor.incarnationId(), descriptor.revision() + 1, descriptor.deploymentUse(),
                    descriptor.storageContract());
            assertThatThrownBy(() -> access.requireMetadataRead(user, "tenant-a", stale, null, null, null))
                    .isInstanceOf(AuthorizationDeniedException.class);
            var blankIdentity = new org.pangrova.connector.api.metadata.table.TableIdentity(
                    "ICEBERG", "", "s3://bucket/orders", "fp");
            assertThatThrownBy(() -> access.requireMetadataRead(
                    user, "tenant-a", descriptor, "raw", "events", blankIdentity))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    private static MetaCatalogDeploymentProjection schemaProjection(SourceAuthorityTaskService source, String type) {
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                "lake", org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE, Map.of("type", type), "",
                java.util.Set.of("tenant-a"), "catalog-inc", 7, org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING);
        assertThat(CatalogInstallationFixtures.prepare(projection, List.of(descriptor), 8).publish()).isTrue();
        var digest = CatalogInstallationFixtures.inventoryDigest(descriptor);
        source.catalogAclCatalog = source.catalogAclCatalog.toBuilder().setProvider("iceberg")
                .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex(digest))).build();
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        source.catalogAclGrants = List.of(catalogGrant(1, "SHOW_SCHEMAS", "CATALOG", "lake", null, null, now),
                catalogGrant(2, "SELECT", "SCHEMA", "lake", "raw", null, now),
                catalogGrant(3, "SELECT", "TABLE", "lake", "mixed", "events", now));
        source.catalogAclRevision = 11;
        source.selectedSchemaAuthorized = true;
        return projection;
    }

    @Test
    void ordinaryMetaNameProjectionMatchesSqlRows() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var projection = schemaProjection(source, "meta");
            var authority = new CoordinatorMetaCatalogAuthority(fixture.runtime);
            var names = new MetaCatalogNameListing(authority, projection);
            var session = metadataSession("tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var schemaSql = new org.pangrova.parser.api.ast.ShowSchemasStatement("lake");
            var schemas = names.schemas(session.userIdentity(), session.tenantId(), "lake");
            assertThat(schemas).containsExactly("raw");
            assertThat(QueryExecutionBootstrap.managedSchemas(authority, projection).execute(schemaSql, context).rows())
                    .extracting(row -> row.getString("schema_name")).containsExactlyElementsOf(schemas);

            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            source.catalogAclGrants = List.of(catalogGrant(1, "SHOW_TABLES", "SCHEMA", "lake", "raw", null, now),
                    catalogGrant(2, "SELECT", "SCHEMA", "lake", "raw", null, now));
            var tables = names.tables(session.userIdentity(), session.tenantId(), "lake", "raw");
            assertThat(tables).containsExactly("events", "orders");
            var tableSql = new org.pangrova.parser.api.ast.statement.ShowTablesStatement(List.of("lake", "raw"));
            assertThat(QueryExecutionBootstrap.managedTables(authority, projection).execute(tableSql, context).rows())
                    .extracting(row -> row.getString("table_name")).containsExactlyElementsOf(tables);
        }
    }

    @Test
    void managedTablesRequireShowAndSelectAtTheSameRevision() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var projection = schemaProjection(source, "meta");
            var task = QueryExecutionBootstrap.managedTables(
                    new CoordinatorMetaCatalogAuthority(fixture.runtime), projection);
            var session = metadataSession("tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var sql = new org.pangrova.parser.api.ast.statement.ShowTablesStatement(List.of("lake", "raw"));
            source.selectedSchemaAuthorized = false;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(AccessDeniedException.class);
            assertThat(source.namespaceRequest).isNull();
            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            source.catalogAclGrants = List.of(catalogGrant(1, "SHOW_TABLES", "SCHEMA", "lake", "raw", null, now),
                    catalogGrant(2, "SELECT", "SCHEMA", "lake", "raw", null, now));
            source.selectedSchemaAuthorized = true;
            var rows = task.execute(sql, context);
            assertThat(rows.columnNames()).containsExactly("table_name");
            assertThat(rows.rows()).extracting(row -> row.getString("table_name")).containsExactly("events", "orders");
            assertThat(source.lastCatalogAcl.getPrivilege())
                    .isEqualTo(SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SHOW_TABLES);
            var query = source.namespaceRequest.getVisibleTables();
            assertThat(query.getNamespace()).isEqualTo("raw");
            assertThat(query.getAuthorizationRevision()).isEqualTo(11);
            source.beforeNamespaceReply = () -> source.catalogAclRevision++;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(CatalogBackendException.class);
        }
    }

    @Test
    void managedSchemasPinTheActorRevisionAndNeverExposeAnUnselectedName() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var projection = schemaProjection(source, "meta");
            var task = QueryExecutionBootstrap.managedSchemas(
                    new CoordinatorMetaCatalogAuthority(fixture.runtime), projection);
            var session = metadataSession("tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var sql = new org.pangrova.parser.api.ast.ShowSchemasStatement("lake");
            var rows = task.execute(sql, context);
            assertThat(rows.columnNames()).containsExactly("schema_name");
            assertThat(rows.rows()).extracting(row -> row.getString("schema_name")).containsExactly("raw");
            assertThat(source.aclReads).hasValue(1);
            assertThat(source.lastCatalogAcl.getPrivilege())
                    .isEqualTo(SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SHOW_SCHEMAS);
            assertThat(source.lastCatalogAcl.getCatalog()).isEqualTo("lake");
            var read = source.namespaceRequest;
            assertThat(read.getTenant()).isEqualTo("tenant-a");
            assertThat(read.getPrincipal()).isEqualTo("alice");
            assertThat(read.getCatalog()).isEqualTo("lake");
            assertThat(read.getVisibleNamespaces().getAuthorizationRevision()).isEqualTo(11);
            source.visibleSchemas = List.of();
            assertThat(task.execute(sql, context).rows()).isEmpty();
            source.namespaceFailure = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(AccessDeniedException.class);
            source.namespaceFailure = SourceAuthorityUnavailable.Reason.UNAVAILABLE;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(CatalogBackendException.class);
            source.namespaceFailure = null;
            source.beforeNamespaceReply = () -> source.catalogAclRevision++;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(CatalogBackendException.class);
            source.beforeNamespaceReply = () -> CatalogInstallationFixtures.prepare(projection, List.of(), 8).publish();
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(CatalogBackendException.class);
        }
    }

    @Test
    void managedSchemasDenyMissingScopeAndExternalDeploymentsBeforeListing() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var authority = new CoordinatorMetaCatalogAuthority(fixture.runtime);
            var projection = schemaProjection(source, "rest");
            var task = QueryExecutionBootstrap.managedSchemas(authority, projection);
            var session = metadataSession("tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var sql = new org.pangrova.parser.api.ast.ShowSchemasStatement("lake");
            var foreign = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-b"), Instant.EPOCH);
            assertThatThrownBy(() -> authority.listingAccess(foreign, "tenant-a", "lake", Optional.empty()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(source.aclReads).hasValue(0);
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(CatalogBackendException.class);
            source.selectedSchemaAuthorized = false;
            source.catalogAclGrants = source.catalogAclGrants.subList(1, 3);
            source.catalogAclRevision++;
            assertThatThrownBy(() -> task.execute(sql, context)).isInstanceOf(AccessDeniedException.class);
            assertThat(source.namespaceRequest).isNull();
        }
    }

    private static CoordinatorMetaCatalogAuthority catalogReader(Fixture fixture) {
        var source = fixture.sourceAuthority;
        source.catalogAclCatalog = source.catalogAclCatalog.toBuilder()
                .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("aa".repeat(32)))).build();
        source.catalogAclGrants = List.of(catalogGrant(1, "SELECT", "CATALOG", "lake", null, null,
                Instant.now().truncatedTo(ChronoUnit.MICROS)));
        return new CoordinatorMetaCatalogAuthority(fixture.runtime);
    }

    @Test
    void semanticStatusUsesSelectedActorCutAndFailsClosedOnDenialAndOverflow() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var meta = fixture.sourceAuthority;
            var now = Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS);
            meta.catalogAclRevision = 5;
            meta.catalogAclGrants = List.of(
                    catalogGrant(1, "SELECT", "SCHEMA", "lake", "mixed", null, now),
                    catalogGrant(2, "SHOW_TABLES", "SCHEMA", "lake", "mixed", null, now));
            var session = metadataSession("tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var user = session.userIdentity();
            var acl = authority.semanticAccess(user, "tenant-a");
            var selected = new MetaSemanticViewStore(acl, Optional.empty(), context);
            var service = SemanticViewService.forStatement(selected, acl);
            meta.semanticResult = row -> row.setStatuses(SemanticStatuses.newBuilder().addRows(
                    SemanticStatusObservation.newBuilder().setView("metrics").setVersion(2).setActiveVersion(2)
                            .setValidated(true).setPublicationEpoch(7).setOwnerPrincipal("bob").setCreatedAt(at(now))));
            var statuses = service.show(user, "tenant-a", "lake", "mixed");
            assertThat(statuses).singleElement().satisfies(row -> {
                assertThat(row.active()).isTrue();
                assertThat(row.publicationEpoch()).isEqualTo(7);
                assertThat(row.ownerPrincipal()).isEqualTo("bob");
            });
            assertThat(meta.lastSemantic.getExpectedAuthorizationRevision()).isEqualTo(5);
            assertThat(meta.lastSemantic.getTenant()).isEqualTo("tenant-a");
            assertThat(meta.lastSemantic.getPrincipal()).isEqualTo("alice");
            assertThat(meta.lastSemantic.getStatuses().getLimit()).isEqualTo(10000);
            assertThat(meta.aclReads).hasValue(1);
            meta.semanticResult = row -> row.setTooMany(SemanticTooMany.getDefaultInstance());
            assertThatThrownBy(() -> service.show(user, "tenant-a", "lake", "mixed"))
                    .isInstanceOfSatisfying(PangrovaException.class, e -> assertThat(e.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.COORDINATOR_MEMORY_EXCEEDED));
            meta.denySemantic = true;
            assertThatThrownBy(() -> service.show(user, "tenant-a", "lake", "mixed"))
                    .isInstanceOf(AccessDeniedException.class);
            meta.lastSemantic = null;
            assertThatThrownBy(() -> selected.listVersionStatuses("tenant-b", "lake", "mixed", 1))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> new MetaSemanticViewStore(acl, Optional.empty(),
                    new StatementExecutionContext(context.stateMachine(), "wrong-query", session)))
                    .isInstanceOf(AccessDeniedException.class);
            meta.catalogAclGrants = List.of();
            meta.catalogAclRevision++;
            var revoked = authority.semanticAccess(user, "tenant-a");
            var next = SemanticViewService.forStatement(
                    new MetaSemanticViewStore(revoked, Optional.empty(), context), revoked);
            assertThatThrownBy(() -> next.show(user, "tenant-a", "lake", "mixed"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(meta.lastSemantic).isNull();
            assertThat(meta.aclReads).hasValue(2);
        }
    }

    @Test
    void semanticDefinitionRequiresOriginalNamespaceDigestAndSources() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var meta = fixture.sourceAuthority;
            Instant now = Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS);
            var session = metadataSession("tenant-a");
            var acl = authority.semanticAccess(session.userIdentity(), "tenant-a");
            var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
            var location = OriginalTaskHarness.location();
            var provider = new FrameObjectProvider();
            var definitions = new SemanticDefinitionObjects(new MetaSourceObjects(location, provider));
            var selected = new MetaSemanticViewStore(acl, Optional.of(definitions), context);
            var view = new SemanticViewId("tenant-a", "lake", "mixed", "metrics");
            meta.semanticResult = row -> row.setAbsent(SemanticAbsent.getDefaultInstance());
            assertThat(selected.findVersion(view, 2, SemanticViewStore.Purpose.CREATE)).isEmpty();
            assertThat(meta.lastSemantic.getVersion().getPurpose()).isEqualTo(SemanticVersionQuery.Purpose.CREATE);
            String json = """
                    {"logicalTables":[{"name":"events","source":"lake.raw.events"}]}""";
            String sha = Sha256Digests.sha256Hex(json);
            String path = SemanticDefinitionObjects.path("tenant-a", "q-original", sha);
            byte[] bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            var revision = location.exactTarget(path, bytes.length).acknowledged("version-1");
            provider.contents.put(path, new AtomicReference<>(bytes));
            var entry = SemanticVersionObservation.newBuilder().setView("metrics").setVersion(2)
                    .setOwnerPrincipal("bob").setCreatedAt(at(now)).setValidated(true)
                    .setDefinitionSha256(ByteString.copyFrom(HexFormat.of().parseHex(sha)))
                    .setCanonicalDefinitionRef(semanticReference(revision, sha))
                    .addSources(SemanticSourceTable.newBuilder().setCatalog("lake").setSchema("raw").setTable("events"))
                    .build();
            meta.semanticResult = row -> row.setVersion(entry);
            assertThat(selected.findVersion(view, 2, SemanticViewStore.Purpose.PUBLISH).orElseThrow().definitionJson())
                    .isEqualTo(json);
            assertThat(meta.lastSemantic.getVersion().getPurpose()).isEqualTo(SemanticVersionQuery.Purpose.PUBLISH);
            assertThat(provider.reusedHeads).hasValue(0);
            assertThat(provider.verifiedHeads).hasValue(1);
            var wrong = location.exactTarget(SemanticDefinitionObjects.path("tenant-b", "q-original", sha),
                    bytes.length).acknowledged("version-1");
            var foreign = semanticReference(wrong, sha);
            meta.semanticResult = row -> row.setVersion(entry.toBuilder().setCanonicalDefinitionRef(foreign));
            assertThatThrownBy(() -> selected.findVersion(view, 2, SemanticViewStore.Purpose.PUBLISH))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("could not be verified");
            assertThat(provider.verifiedHeads).hasValue(1);
            meta.semanticResult = row -> row.setVersion(entry.toBuilder().setSources(
                    0, entry.getSources(0).toBuilder().setTable("foreign")));
            assertThatThrownBy(() -> selected.findVersion(view, 2, SemanticViewStore.Purpose.PUBLISH))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("could not be verified");
            meta.semanticResult = row -> row.setVersion(entry);
            provider.contents.get(path).set(new byte[bytes.length]);
            assertThatThrownBy(() -> selected.findVersion(view, 2, SemanticViewStore.Purpose.PUBLISH))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("could not be verified");
            assertThat(provider.puts).hasValue(0);
        }
    }

    private static ByteString semanticReference(ExactObjectRevision revision, String digest)
            throws java.io.IOException {
        var bytes = new java.io.ByteArrayOutputStream();
        try (var out = new java.io.DataOutputStream(bytes)) {
            out.writeByte(1);
            out.write(HexFormat.of().parseHex(revision.scopeSha256()));
            out.writeUTF(revision.objectKey());
            out.writeUTF(revision.versionId());
            out.writeLong(revision.sizeBytes());
            out.write(HexFormat.of().parseHex(digest));
        }
        return ByteString.copyFrom(bytes.toByteArray());
    }

    @Test
    void managedDdlRechecksNamespaceGrantsAndBothRenameTargets() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var control = new CoordinatorMetaAccessControl(catalogReader(fixture));
            var meta = fixture.sourceAuthority;
            meta.catalogAclCatalog = meta.catalogAclCatalog.toBuilder().setProvider("iceberg").build();
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            meta.catalogAclGrants = List.of(
                    catalogGrant(1, "ALL", "SCHEMA", "lake", "raw", null, now),
                    catalogGrant(2, "CREATE_SCHEMA", "CATALOG", "lake", null, null, now),
                    catalogGrant(3, "RENAME_TABLE", "SCHEMA", "lake", "mixed", null, now));
            control.checkCanCreateSchema(user, "lake", "raw");
            control.checkCanAlterSchema(user, "lake", "raw");
            control.checkCanDropSchema(user, "lake", "raw");
            control.checkCanCreateTable(user, "lake", "raw", "events");
            control.checkCanDropTable(user, "lake", "raw", "events");
            control.checkCanAlterTable(user, "lake", "raw", "events");
            assertThatThrownBy(() -> control.checkCanCreateSchema(user, "lake", "private"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkCanRenameTable(user, "lake", "raw", "events", "lake", "mixed", "new"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.catalogAclRevision++;
            meta.catalogAclGrants = List.of(
                    catalogGrant(1, "RENAME_TABLE", "SCHEMA", "lake", "raw", null, now),
                    catalogGrant(2, "ALL", "SCHEMA", "lake", "mixed", null, now));
            int before = meta.aclReads.get();
            control.checkCanRenameTable(user, "lake", "raw", "events", "lake", "mixed", "new");
            assertThat(meta.aclReads).hasValue(before + 1);
            assertThatThrownBy(() -> control.checkCanRenameTable(user, "lake", "raw", "events",
                    "other", "mixed", "new")).isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkCanCreateTable(user, "lake", "mixed", "*"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.catalogAclRevision++;
            meta.catalogAclGrants = List.of(catalogGrant(1, "ALL", "TABLE", "lake", "mixed", "new", now));
            assertThatThrownBy(() -> control.checkCanDropTable(user, "lake", "mixed", "new"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkCanAlterTable(user, "lake", "mixed", "new"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkCanCreateTable(user, "lake", "mixed", "new"))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void qualityRuleScopeRequiresCurrentNamespaceAndNeverGrantsDataReads() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var meta = fixture.sourceAuthority;
            var control = new CoordinatorMetaFileAccessControl(new CoordinatorMetaFileAuthority(fixture.runtime),
                    new CoordinatorMetaAccessControl(authority));
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var select = catalogGrant(1, "SELECT", "SCHEMA", "lake", "mixed", null, now);
            var alter = catalogGrant(2, "ALTER", "SCHEMA", "lake", "mixed", null, now);
            meta.catalogAclGrants = List.of(select, alter);
            meta.selectedSchemaAuthorized = true;
            control.checkQualityRuleMetadata(user, "tenant-a", "lake", "mixed", "orders", true);
            assertThat(meta.lastCatalogAcl.getPrivilege()).isEqualTo(SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SELECT);
            assertThat(meta.lastCatalogAcl.getCatalog()).isEqualTo("lake");
            assertThat(meta.lastCatalogAcl.getSchema()).isEqualTo("mixed");
            assertThat(meta.lastCatalogAcl.getTable()).isEmpty();
            assertThatThrownBy(() -> control.checkCanSelectFromTable(user, "lake", "mixed", "orders"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkQualityRuleMetadata(user, "tenant-b", "lake", "mixed", "orders", false))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(meta.aclReads).hasValue(1);
            control.checkQualityRun(user, "tenant-a", "lake", "mixed", "orders");
            assertThatThrownBy(() -> control.checkQualityRun(user, "tenant-b", "lake", "mixed", "orders"))
                    .isInstanceOf(AccessDeniedException.class);
            meta.catalogAclRevision++;
            meta.catalogAclGrants = List.of(select, catalogGrant(3, "ALTER", "TABLE", "lake", "mixed", "orders", now));
            control.checkQualityRuleMetadata(user, "tenant-a", "lake", "mixed", "orders", false);
            assertThatThrownBy(() -> control.checkQualityRuleMetadata(user, "tenant-a", "lake", "mixed", "orders", true))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.catalogAclRevision++;
            meta.catalogAclGrants = List.of();
            meta.selectedSchemaAuthorized = false;
            assertThatThrownBy(() -> control.checkQualityRun(user, "tenant-a", "lake", "mixed", "orders"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> control.checkQualityRuleMetadata(user, "tenant-a", "lake", "mixed", "orders", false))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void semanticStatementChecksAllTargetsOnOneRosterWithoutOpeningTableAccess() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var meta = fixture.sourceAuthority;
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var view = new SemanticViewId("tenant-a", "lake", "mixed", "metrics");
            var source = new QualifiedTableName("lake", "raw", "events");
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            meta.catalogAclGrants = List.of(
                    catalogGrant(1, "CREATE_TABLE", "TABLE", "lake", "mixed", "metrics", now),
                    catalogGrant(2, "ALTER", "TABLE", "lake", "mixed", "metrics", now),
                    catalogGrant(3, "SELECT", "TABLE", "lake", "raw", "events", now),
                    catalogGrant(4, "SELECT", "SCHEMA", "lake", "mixed", null, now),
                    catalogGrant(5, "SHOW_TABLES", "SCHEMA", "lake", "mixed", null, now));
            var access = authority.semanticAccess(user, "tenant-a");
            access.checkCreate(user, view);
            access.checkPublish(user, view);
            access.checkSource(user, "tenant-a", source);
            access.checkShow(user, "tenant-a", "lake", "mixed");
            assertThat(meta.lastCatalogAcl.getTenant()).isEqualTo("tenant-a");
            assertThat(meta.lastCatalogAcl.getPrincipal()).isEqualTo("alice");
            assertThat(meta.lastCatalogAcl.getMembershipOnly()).isFalse();
            assertThat(meta.lastCatalogAcl.getResolveTenantFromPrincipal()).isFalse();
            assertThatThrownBy(() -> access.checkShow(user, "tenant-a", "lake", "raw"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> access.checkSource(user, "tenant-a",
                    new QualifiedTableName("lake", "raw", "other"))).isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> access.checkCreate(user,
                    new SemanticViewId("tenant-b", "lake", "mixed", "metrics")))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> access.checkPublish(
                    new UserIdentity("bob", user.groups(), user.attributes(), Instant.EPOCH), view))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> authority.semanticAccess(user, "tenant-b"))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(meta.aclReads).hasValue(1);
            var ordinary = new CoordinatorMetaAccessControl(authority);
            assertThatThrownBy(() -> ordinary.checkCanSelectFromTable(user, "lake", "raw", "events"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> ordinary.checkCanCreateTable(user, "lake", "mixed", "metrics"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> ordinary.checkCanAlterTable(user, "lake", "mixed", "metrics"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(meta.aclReads).hasValue(3);

            meta.catalogAclGrants = List.of();
            meta.catalogAclRevision++;
            var revoked = authority.semanticAccess(user, "tenant-a");
            assertThatThrownBy(() -> revoked.checkCreate(user, view)).isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> revoked.checkPublish(user, view)).isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> revoked.checkSource(user, "tenant-a", source))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(meta.aclReads).hasValue(4);
            fixture.runtime.beginDrain();
            assertThatThrownBy(() -> access.checkPublish(user, view)).isInstanceOf(CatalogBackendException.class);
        }
    }

    @Test
    void semanticStatementCannotRenewItsOwnObservation() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(1);
            var user = metadataSession("tenant-a").userIdentity();
            var access = authority.semanticAccess(user, "tenant-a");
            var source = new QualifiedTableName("lake", "raw", "events");
            access.checkSource(user, "tenant-a", source);
            await().atMost(Duration.ofSeconds(3))
                    .until(() -> !Instant.now().isBefore(fixture.sourceAuthority.aclExpiresAt));
            assertThatThrownBy(() -> access.checkSource(user, "tenant-a", source))
                    .isInstanceOf(CatalogBackendException.class);
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
        }
    }

    @Test
    void drainingRevokesCatalogAccessBeforeTheRemoteObservationExpires() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var access = authority.read("tenant-a", "alice");
            assertThat(access.visibleCatalogNames()).containsExactly("lake");
            assertThat(access.canSelectTable("lake", "raw", "events")).isTrue();
            fixture.runtime.beginDrain();
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.runtime.registeredLeaseLive()).isTrue();
            assertThatThrownBy(access::visibleCatalogNames).isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.catalog("lake")).isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canAccessCatalog("lake")).isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canAccessSchema("lake", "raw"))
                    .isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canShowSchemas("lake")).isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canShowTables("lake", "raw"))
                    .isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canShowColumns("lake", "raw", "events"))
                    .isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> access.canSelectTable("lake", "raw", "events"))
                    .isInstanceOf(CatalogBackendException.class);
            assertThatThrownBy(() -> authority.read("tenant-a", "alice"))
                    .isInstanceOf(CatalogBackendException.class);
            assertThat(fixture.sourceAuthority.aclExpiresAt).isAfter(Instant.now());
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
        }
    }

    @Test
    void drainingBeforeCatalogReplySuppressesTheInFlightObservation() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            var reply = new java.util.concurrent.CompletableFuture<Runnable>();
            fixture.sourceAuthority.deliverAcl = reply::complete;
            var reader = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var pending = reader.submit(() -> authority.read("tenant-a", "alice"));
                Runnable deliver = reply.get(3, java.util.concurrent.TimeUnit.SECONDS);
                fixture.runtime.beginDrain();
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                assertThat(fixture.runtime.registeredLeaseLive()).isTrue();
                deliver.run();
                assertThatThrownBy(() -> pending.get(3, java.util.concurrent.TimeUnit.SECONDS))
                        .hasCauseInstanceOf(CatalogBackendException.class)
                        .hasRootCauseMessage("Coordinator Meta hard lease is not Ready");
                assertThat(fixture.sourceAuthority.aclExpiresAt).isAfter(Instant.now());
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                reader.shutdownNow();
                assertThat(reader.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void catalogAccessCannotRefreshAnExpiredObservationWhileCoordinatorRemainsReady() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = catalogReader(fixture);
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(1);
            var access = authority.read("tenant-a", "alice");
            assertThat(access.canAccessCatalog("lake")).isTrue();
            await().atMost(Duration.ofSeconds(3))
                    .until(() -> !Instant.now().isBefore(fixture.sourceAuthority.aclExpiresAt));
            assertThat(fixture.runtime.readyLeaseLive()).isTrue();
            assertThatThrownBy(access::visibleCatalogNames).isInstanceOf(CatalogBackendException.class);
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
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
        return metadataSession(tenant, new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH));
    }

    private static QuerySession metadataSession(String tenant, UserIdentity user) {
        return new QuerySession("query-metadata", Map.of(), user, tenant, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static org.pangrova.metadata.catalog.registry.CatalogRegistry inventoryRegistry(
            MetaCatalogDeploymentProjection projection) {
        var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                "lake", org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "lance",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake"), "", java.util.Set.of("tenant-a"),
                "catalog-inc", 7, org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING);
        assertThat(CatalogInstallationFixtures.prepare(projection, List.of(descriptor), 8).publish()).isTrue();
        return new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(),
                projection, d -> new org.pangrova.metadata.connector.ConnectorCatalogHandle(
                        d, new MetadataInventoryConnector()), null, null);
    }

    static class MetadataInventoryConnector implements org.pangrova.connector.api.plugin.Connector {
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

    static class InventoryMetadata implements org.pangrova.connector.api.metadata.ConnectorMetadata {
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
        private record ManagedTarget(SchemaTableName name) implements ConnectorTableHandle {}

        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return name.equals(new SchemaTableName("raw", "images")) ? new ManagedTarget(name) : null;
        }
        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session,
                ConnectorTableHandle handle) {
            var column = new ConnectorTableMetadata.Column("photo", org.pangrova.types.enums.PangrovaType.STRUCT,
                    java.util.OptionalInt.empty(),
                    org.pangrova.types.mapping.PangrovaTypeConverter.fromSqlTypeName("FILE"));
            return new ConnectorTableMetadata(((ManagedTarget) handle).name(), List.of("photo"), List.of(column),
                    Map.of("pangrova.file.column.photo", "true", "pangrova.file.storage.photo", "MANAGED"));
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
    void semanticProviderRequiresItsOwnCurrentEnrollmentAndClosesWithRuntime() throws Exception {
        try (var fixture = new MetaAuthorityFixture(true, true)) {
            var runtime = new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, CoordinatorMetaRuntime.Tuning.defaults(), fixture.sqlSessionSettings);
            try (runtime) {
                runtime.start(18080);
                var selected = runtime.semanticDefinitionProvider().orElseThrow();
                var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(3));
                var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(3));
                var proof = selected.currentProviderActor(deadline, workflow);
                assertThat(selected.requireProviderActor(proof, workflow).certificate())
                        .isEqualTo(fixture.selected.semanticDefinitionProvider().orElseThrow().leafSha256());
                assertThatThrownBy(() -> runtime.semanticDefinitionAuthority().requireProviderActor(proof, workflow))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
                assertThatThrownBy(() -> runtime.catalogConfigProviderAuthority().requireProviderActor(proof, workflow))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
                runtime.beginDrain();
                assertThatThrownBy(runtime::semanticDefinitionProvider).isInstanceOf(IllegalStateException.class);
            }
            assertThatThrownBy(runtime::semanticDefinitionProvider).isInstanceOf(IllegalStateException.class);
            fixture.sourceAuthority.definitionLeaf = fixture.clientLeaf;
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, CoordinatorMetaRuntime.Tuning.defaults(), fixture.sqlSessionSettings))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
        }
    }

    @Test
    void catalogConfigProviderUsesOnlyItsEnrolledMtlsChannelAndClosesWithRuntime() throws Exception {
        try (var fixture = new MetaAuthorityFixture(true)) {
            var runtime = new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING, fixture.sqlSessionSettings);
            var authority = runtime.catalogConfigProviderAuthority();
            try (runtime) {
                assertThat(runtime.hasCatalogConfigProvider()).isTrue();
                Instant deadline = Instant.now().plusSeconds(3);
                var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(3));
                var proof = authority.currentProviderActor(deadline, workflow);
                var actor = authority.requireProviderActor(proof, workflow);
                assertThat(actor.certificate()).isEqualTo(fixture.selected.catalogConfigProvider()
                        .orElseThrow().leafSha256());
                assertThatThrownBy(() -> runtime.sourceCatalogAuthority().requireProviderActor(proof, workflow))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
                assertThatThrownBy(() -> runtime.sourceCatalogAuthority().currentProviderActor(deadline, workflow))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
            }
            assertThat(runtime.hasCatalogConfigProvider()).isFalse();
            assertThatThrownBy(runtime::catalogConfigProviderAuthority).isInstanceOf(IllegalStateException.class);
            var end = Instant.now().plusSeconds(3);
            assertThatThrownBy(() -> authority.currentProviderActor(end,
                    MetaCallDeadline.start(end, Duration.ofSeconds(3))))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
            fixture.sourceAuthority.catalogLeaf = fixture.clientLeaf;
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING, fixture.sqlSessionSettings))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("enrollment differs");
        }
    }

    @Test
    void dedicatedIssuerAndJournalProviderChannelsUseSelectedMtls() throws Exception {
        try (var fixture = new Fixture()) {
            assertThat(fixture.runtime.hasCatalogConfigProvider()).isFalse();
            assertThatThrownBy(fixture.runtime::catalogConfigProviderAuthority)
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("CatalogConfigProvider");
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
            missing.configureMetaDeployment(fixture.selected);
            assertThatThrownBy(missing::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("meta.client.authentication-issuer");
        }
    }

    @FunctionalInterface
    private interface BaselineObserver extends CoordinatorCatalogSynchronizer.Installer {
        @Override
        default CatalogPublication installChanges(VerifiedCoordinatorCatalogInvalidation interval,
                CatalogConfigProviderPolicy policy, int maximumCatalogs) {
            throw new AssertionError("Unexpected journal changes");
        }
    }

    @Test
    void configuredCatalogBaselineInstallerClosesBeforeReadyAndFailureFailClosed() throws Exception {
        try (var fixture = new Fixture()) {
            var installed = new AtomicInteger();
            fixture.runtime.configureCatalogBaselineInstaller((BaselineObserver) (baseline, policy, maximum) -> {
                assertThat(baseline.records()).isEmpty();
                assertThat(policy.keyPrefix()).isEqualTo("private/config");
                assertThat(fixture.coordinator.policyReads).hasValue(1);
                assertThat(maximum).isEqualTo(1024);
                assertThat(fixture.coordinator.events).containsExactly("register");
                baseline.requireLive();
                installed.incrementAndGet();
                return CatalogPublication.UNCHANGED;
            });
            fixture.runtime.start(18080);
            assertThat(installed).hasValue(1);
            assertThat(fixture.coordinator.policyReadsAtReady).isEqualTo(2);
            assertThat(fixture.coordinator.events).containsExactly("register", "markReady");
        }
        try (var fixture = new Fixture()) {
            fixture.runtime.configureCatalogBaselineInstaller((BaselineObserver) (baseline, policy, maximum) -> {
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
    void invalidOrChangedProviderPolicyFencesEvenAnEmptyBaselineBeforeReady() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.coordinator.wrongPolicyCommitment = true;
            assertThatThrownBy(() -> fixture.runtime.start(18080))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("policy commitment");
            assertThat(fixture.coordinator.policyReads).hasValue(1);
            assertThat(fixture.coordinator.events).containsExactly("register");
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
        }
        try (var fixture = new Fixture()) {
            var projection = new MetaCatalogDeploymentProjection();
            var prior = CatalogInstallationFixtures.descriptor();
            assertThat(CatalogInstallationFixtures.prepare(projection, List.of(prior), 1).publish()).isTrue();
            fixture.runtime.configureCatalogBaselineInstaller((BaselineObserver) (baseline, policy, maximum) -> {
                assertThat(baseline.records()).isEmpty();
                var removal = CatalogInstallationFixtures.prepare(projection, List.of(), maximum);
                fixture.coordinator.changeQualification = true;
                return removal;
            });
            assertThatThrownBy(() -> fixture.runtime.start(18080))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("qualification changed");
            assertThat(fixture.coordinator.policyReads).hasValue(2);
            assertThat(projection.getCatalogDescriptor(prior.name())).contains(prior);
            assertThat(projection.findCatalogDescriptorRevision(prior.name(), prior.incarnationId(), prior.revision()))
                    .contains(prior);
            assertThat(fixture.coordinator.events).containsExactly("register");
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
        }
    }

    @Test
    void unavailableJournalFencesUntilVerifiedAndExplicitResyncInstallsANewBaseline() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.coordinator.failJournal = true;
            fixture.runtime.start(18080);
            await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.journalReads.get() >= 2);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.baselines).hasValue(1);
            assertThat(fixture.coordinator.intervalCommits).hasValue(0);
            fixture.coordinator.failJournal = false;
            await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.intervalCommits.get() == 1
                    && fixture.runtime.readyLeaseLive());
            fixture.coordinator.resyncJournal = true;
            await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.baselines.get() == 2
                    && fixture.runtime.readyLeaseLive());
            assertThat(fixture.coordinator.intervalCommits).hasValue(1);
            fixture.runtime.beginDrain();
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING);
        }
    }

    @Test
    void showCatalogsUsesAuthenticatedMetaProjectionWithoutJdbcOrConnectorHandles() throws Exception {
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = CatalogInstallationFixtures.descriptor();
        var payload = CatalogInstallationFixtures.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var reads = new AtomicInteger();
        try (var issuer = new SignedOidcIssuer();
                var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.coordinator.policyScope = location.revisionScopeSha256();
            fixture.runtime.configureCatalogBaselineInstaller(MetaCatalogBaselineInstaller.forProjection(
                    projection, location, CatalogInstallationFixtures.provider(
                            CatalogInstallationFixtures.exactAccessor(payload, reads))));
            fixture.runtime.start(18080);
            var record = CatalogInstallationFixtures.record(payload, location);
            fixture.coordinator.change = record;
            await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.intervalCommits.get() == 1
                    && fixture.runtime.readyLeaseLive());
            assertThat(projection.getCatalogDescriptor(descriptor.name())).contains(descriptor);

            var source = fixture.sourceAuthority;
            source.allowedCatalogs = List.of(descriptor.name());
            source.catalogAclCatalog = SourceCatalogAclCatalog.newBuilder()
                    .setCatalogName(descriptor.name()).setCatalogIncarnation(descriptor.incarnationId())
                    .setDescriptorRevision(descriptor.revision()).setDescriptorSha256(record.getDescriptorSha256())
                    .setProvider(descriptor.provider()).setCatalogType(descriptor.type().name())
                    .setCatalogState(descriptor.state().name()).setDeploymentUse(descriptor.deploymentUse().name())
                    .addAllAllowedTenants(descriptor.allowedTenants().stream().sorted().toList()).build();
            var config = PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                    "tenant.enabled", "true", "security.enabled", "true",
                    "security.auth.type", "OAUTH2", "security.auth.properties.issuer-uri", issuer.uri(),
                    "security.auth.properties.audience", "pangrova")));
            var security = SecurityBootstrap.meta(config, () -> fixture.runtime);
            try {
                security.start();
                var user = authenticateMetaSession(security.authenticationManager(), issuer).identity();
                verifyProjectedCatalogListing(fixture, security, user, projection);
                assertThat(reads).hasValue(2);
            } finally {
                security.shutdown();
            }
        }
    }

    private static void verifyProjectedCatalogListing(Fixture fixture, SecurityBootstrap security, UserIdentity user,
            MetaCatalogDeploymentProjection projection) {
        var source = fixture.sourceAuthority;
        var session = metadataSession("tenant-a", user);
        var sessions = new MetaSqlSessionStore(fixture.runtime.sourceIssuerAuthority(), ignored -> Optional.empty());
        var authority = security.metaCatalogAuthority();
        assertThatThrownBy(() -> QueryExecutionBootstrap.metaSessionTasks(authority, projection, null))
                .isInstanceOf(IllegalStateException.class);
        var factory = new MetadataExecutionFactory(
                QueryExecutionBootstrap.metaSessionTasks(authority, projection, sessions));
        var dispatcher = new StatementDispatcher(
                new StatementDispatcherContext(null, List.of(factory), List.of(), security.accessControl()),
                QueryStateMachine::reserveJournalStatement);
        var show = TimeTravelSqlClauses.extract("SHOW CATALOGS").statement();
        assertThat(dispatcher.isRoutable(show)).isTrue();
        assertThat(dispatcher.isRoutable(TimeTravelSqlClauses.extract("SET 'schema' = 'analytics'").statement()))
                .isTrue();
        assertThat(dispatcher.isRoutable(TimeTravelSqlClauses.extract("SHOW TABLES").statement())).isFalse();
        var context = new StatementExecutionContext(new QueryStateMachine(), session.queryId(), session);
        int before = source.aclReads.get();
        assertThatThrownBy(() -> dispatcher.tryDispatch(context.stateMachine(), show, session.queryId(), session))
                .hasMessageContaining("Coordinator statement grant");
        assertThat(source.aclReads).hasValue(before);

        // Exercise the registered metadata task separately from the durable dispatcher reservation above.
        var original = source.catalogAclCatalog;
        var grants = List.of(catalogGrant(1, "SELECT", "CATALOG", original.getCatalogName(), null, null,
                Instant.now().truncatedTo(ChronoUnit.MICROS)));
        source.catalogAclGrants = grants;
        var result = factory.execute(show, context);
        assertThat(result.columnNames()).containsExactly("catalog_name");
        assertThat(result.rows()).extracting(row -> row.getString("catalog_name"))
                .containsExactly(original.getCatalogName());
        assertThat(source.aclReads).hasValue(before + 1);
        source.catalogAclGrants = List.of();
        source.catalogAclRevision++;
        var denied = factory.execute(show, context);
        assertThat(denied.columnNames()).containsExactly("catalog_name");
        assertThat(denied.rows()).isEmpty();
        source.catalogAclGrants = grants;
        source.catalogAclRevision++;
        source.catalogAclCatalog = original.toBuilder().setDescriptorSha256(
                ByteString.copyFrom(HexFormat.of().parseHex("ab".repeat(32)))).build();
        assertThatThrownBy(() -> factory.execute(show, context)).isInstanceOf(CatalogBackendException.class)
                .hasMessageContaining("installed baseline");
        source.catalogAclCatalog = original.toBuilder().setDescriptorRevision(original.getDescriptorRevision() + 1)
                .build();
        assertThatThrownBy(() -> factory.execute(show, context)).isInstanceOf(CatalogBackendException.class);
        source.catalogAclCatalog = original;
        source.catalogAclUnavailable = true;
        source.catalogAclUnavailableReason = SourceAuthorityUnavailable.Reason.UNAVAILABLE;
        assertThatThrownBy(() -> factory.execute(show, context)).isInstanceOf(CatalogBackendException.class);
        assertThat(source.aclReads).hasValue(before + 5);
        source.catalogAclUnavailable = false;
        fixture.runtime.beginDrain();
        assertThatThrownBy(() -> factory.execute(show, context)).isInstanceOf(CatalogBackendException.class);
        assertThat(source.aclReads).hasValue(before + 5);
    }

    @Test
    void realJournalInstallationMaterializesOneExactAffectedRevisionAndCommitsOnce() throws Exception {
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = CatalogInstallationFixtures.descriptor();
        var config = CatalogInstallationFixtures.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var reads = new AtomicInteger();
        try (var cache = new org.pangrova.metadata.cache.TieredMetadataCache()) {
            var registry = new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                    org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(),
                    projection, d -> new org.pangrova.metadata.connector.ConnectorCatalogHandle(
                            d, new MetadataInventoryConnector()), null, null);
            registry.initialize();
            try (var fixture = new Fixture()) {
                fixture.coordinator.policyScope = location.revisionScopeSha256();
                fixture.runtime.configureCatalogBaselineInstaller(new MetaCatalogBaselineInstaller(
                        projection, registry, cache, location, CatalogInstallationFixtures.provider(
                                CatalogInstallationFixtures.exactAccessor(config, reads))));
                fixture.runtime.start(18080);
                assertThat(registry.listCatalogNames()).isEmpty();
                fixture.coordinator.change = CatalogInstallationFixtures.record(config, location);
                await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.intervalCommits.get() == 1
                        && fixture.runtime.readyLeaseLive());
                assertThat(projection.getCatalogDescriptor(descriptor.name())).contains(descriptor);
                assertThat(registry.listCatalogNames()).containsExactly(descriptor.name());
                int observed = fixture.coordinator.journalReads.get();
                await().atMost(Duration.ofSeconds(5)).until(() -> fixture.coordinator.journalReads.get() > observed);
                assertThat(fixture.coordinator.intervalCommits).hasValue(1);
                assertThat(fixture.coordinator.baselines).hasValue(1);
                assertThat(reads).hasValue(2);
            } finally {
                registry.shutdown();
            }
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
    void trainingDatasetExportReadsSelectedMetaProfile() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var factory = trainingQuery(fixture).materializationFactory();
            var storage = factory.trainingDatasetStorage(new AuditEventEmitter(event -> {}));
            var current = storage.profiles().getCurrentRevision("media").orElseThrow();
            assertThat(current.incarnationId()).isEqualTo("11111111-2222-3333-4444-555555555555");
            assertThat(current.revision()).isEqualTo(1);
            assertThat(current.profile().bucket()).isEqualTo("bucket");
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(1);

            fixture.sourceAuthority.unavailableFileReads = true;
            assertThatThrownBy(() -> storage.profiles().getCurrentRevision("media"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("read storage profile");
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(2);
        }
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void trainingExternalStageRechecksSelectedMetaAuthority() throws Exception {
        String property = "pangrova.dataset.external-stage-media-qualification";
        String previous = System.getProperty(property);
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var factory = trainingQuery(fixture).materializationFactory();
            var audit = new AuditEventEmitter(event -> {});
            System.clearProperty(property);
            assertThat(factory.trainingDatasetStorage(audit).externalMediaProofs()).isEmpty();
            System.setProperty(property, "true");
            assertThat(factory.trainingDatasetStorage(audit).externalMediaProofs()).isPresent();
            var source = fixture.sourceAuthority;
            source.externalStage = true;
            var stageOnly = source.catalogAclGrants;
            var grants = new ArrayList<>(stageOnly);
            grants.add(catalogGrant(3, "READ_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, null,
                    Instant.now().truncatedTo(ChronoUnit.MICROS)));
            source.catalogAclGrants = List.copyOf(grants);
            var access = factory.externalStageAccess(audit).orElseThrow();
            var alice = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var stage = new StageHeadScope(SOURCE_FILE_SPACE_ID, Instant.ofEpochSecond(1_700_000_000L),
                    "media", "11111111-2222-3333-4444-555555555555", 1);
            access.requireCurrentRetentionStage(alice, "tenant-a", stage);
            assertThat(source.aclReads).hasValue(1);
            assertThat(source.fileCalls).hasValue(2);

            var replaced = new StageHeadScope(stage.stageId(), stage.stageRevision(), stage.profileName(),
                    "11111111-2222-3333-4444-555555555556", stage.profileRevision());
            assertThatThrownBy(() -> access.requireCurrentRetentionStage(alice, "tenant-a", replaced))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                    .hasMessageContaining("storage source changed");
            source.catalogAclRevision++;
            source.catalogAclGrants = stageOnly;
            assertThatThrownBy(() -> access.requireCurrentRetentionStage(alice, "tenant-a", stage))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThat(source.aclReads).hasValue(3);
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void independentPublicationCannotOrderMetaStageRevocations() throws Exception {
        String property = "pangrova.dataset.external-stage-media-qualification";
        String previous = System.getProperty(property);
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var factory = trainingQuery(fixture).materializationFactory();
            var source = fixture.sourceAuthority;
            source.externalStage = true;
            var stageOnly = source.catalogAclGrants;
            var grants = new ArrayList<>(stageOnly);
            grants.add(catalogGrant(3, "READ_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, null,
                    Instant.now().truncatedTo(ChronoUnit.MICROS)));
            source.catalogAclGrants = List.copyOf(grants);
            System.setProperty(property, "true");
            var audit = new AuditEventEmitter(event -> {});
            var access = factory.externalStageAccess(audit).orElseThrow();
            var alice = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var stage = new StageHeadScope(SOURCE_FILE_SPACE_ID, Instant.ofEpochSecond(1_700_000_000L),
                    "media", "11111111-2222-3333-4444-555555555555", 1);
            org.pangrova.security.api.authorization.AuthorizationPublication publication = other -> {
                throw new AssertionError("An independent publisher must never be offered a Meta FILE order");
            };
            access.requireCurrentRetentionStage(alice, "tenant-a", stage);
            assertThatThrownBy(() -> access.requirePublicationOrder(publication))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                    .hasMessageContaining("No shared authorization order");
            source.catalogAclRevision++;
            source.catalogAclGrants = stageOnly;
            assertThatThrownBy(() -> access.requireCurrentRetentionStage(alice, "tenant-a", stage))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThat(source.aclReads).hasValue(2);
            assertThatThrownBy(() -> access.requirePublicationOrder(publication))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                    .hasMessageContaining("No shared authorization order");
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    private static QueryBootstrap trainingQuery(Fixture fixture) {
        assertThat(QueryBootstrap.class.getDeclaredConstructors()).allSatisfy(constructor ->
                assertThat(constructor.getParameterTypes()).doesNotContain(javax.sql.DataSource.class));
        installStageGrants(fixture);
        var access = stagePort(AccessControl.class, null);
        var defaults = CoordinatorBootstrapConfig.withDefaults("training-read", 0);
        var config = new CoordinatorBootstrapConfig(defaults.core(), defaults.featureFlags(), defaults.query(),
                defaults.transport(), defaults.workerHealth(),
                CoordinatorBootstrapConfig.SecurityConfig.internalRequestsOnly("training-read-internal-secret"), null);
        return new QueryBootstrap(config, new NoOpTracingProvider(), null, access, null, null,
                Optional.empty(), Optional.empty(), null, null, null,
                Optional.empty(),
                CoordinatorQueryReleasePolicies.unavailable(), fixture.runtime);
    }

    @Test
    void privateHostOwnsActualInstalledOssScopeAndNeverRegistersPublicOrChildPorts() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            PrivateExactStageRuntimeTest.verifyPrivateHost(temporary, fixture.runtime);
            assertThat(fixture.sourceAuthority.stagePoll.getIncludeFrozenWrites()).isFalse();
            assertThat(fixture.sourceAuthority.stagePoll.getExact()).isTrue();
            assertThat(fixture.sourceAuthority.stagePoll.getLimit()).isEqualTo(8);
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(1);
            var requests = QueryFileServices.fromMeta(fixture.runtime).stageImports();
            assertThat(requests.pending(true, true, 0, 1).ids()).isEmpty();
            assertThat(fixture.sourceAuthority.stagePoll.getIncludeFrozenWrites()).isTrue();
            assertThat(fixture.sourceAuthority.stagePoll.getExact()).isTrue();
            assertThatThrownBy(() -> requests.pending(false, true, 0, 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(2);
        }
    }

    @Test
    void fileRegistryAdaptersUseAuthenticatedCoordinatorEnrollmentAndExactSourceRoute() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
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
    void fileRegistryRequiresLocalReadinessButKeepsAnEnteredMutationReceipt() throws Exception {
        var defaults = CoordinatorMetaRuntime.Tuning.defaults();
        var tuning = new CoordinatorMetaRuntime.Tuning(defaults.lease(), defaults.renewal(), TUNING.workerRefresh(),
                defaults.callBudget(), defaults.baselineBudget(), defaults.workerListDeadline(),
                defaults.baselineLimits());
        try (var fixture = new Fixture(tuning)) {
            fixture.runtime.start(18080);
            var spaces = new MetaFileSpaceRegistry(fixture.runtime);
            var profiles = new MetaStorageProfileRegistry(fixture.runtime);
            var definition = new org.pangrova.file.api.space.FileSpaceDefinition(
                    org.pangrova.file.api.enums.FileSpaceType.STAGE, "lake", "raw", "events",
                    false, "", "", true, "first", "writer");
            Runnable fence = () -> {
                int polls = fixture.coordinator.journalReads.get();
                fixture.coordinator.failJournal = true;
                await().atMost(Duration.ofSeconds(3)).until(() ->
                        fixture.coordinator.journalReads.get() > polls && !fixture.runtime.readyLeaseLive());
            };
            fixture.sourceAuthority.beforeFileReply.set(fence);
            assertThatThrownBy(() -> profiles.get("media"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("hard lease is not Ready");
            assertThat(fixture.runtime.registeredLeaseLive()).isTrue();
            assertThatThrownBy(() -> fixture.runtime.requireExistingExecutionLease(executionBudget()))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> spaces.create(definition, false))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("hard lease is not Ready");
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(1);

            fixture.coordinator.failJournal = false;
            await().atMost(Duration.ofSeconds(3)).until(fixture.runtime::readyLeaseLive);
            fixture.sourceAuthority.beforeFileReply.set(fence);
            var known = spaces.create(definition, false);
            assertThat(known.id()).isEqualTo(SOURCE_FILE_SPACE_ID);
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(2);
            fixture.coordinator.failJournal = false;
            await().atMost(Duration.ofSeconds(3)).until(fixture.runtime::readyLeaseLive);
            assertThat(spaces.find(known.id())).contains(known);
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(3);

            // A lost response does not become a refusal or authorize another submission.
            fixture.sourceAuthority.loseProfileDropReply = true;
            fixture.sourceAuthority.withholdFileReceipt = true;
            assertThatThrownBy(() -> profiles.unregister("media"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .satisfies(error -> assertThat(io.grpc.Status.fromThrowable(error).getCode())
                            .isEqualTo(io.grpc.Status.Code.UNKNOWN));
            assertThat(fixture.sourceAuthority.fileCalls).hasValue(4);
            assertSingleFileLookup(fixture.sourceAuthority);
        }
    }

    @Test
    void stageWorkUsesTheOriginalExecutionAndSealsOnlyTheObservedSelection() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            fixture.sourceAuthority.stageOriginal = MetaStageImportSubmission.encode(MetaStageImportIntentsTest.original());
            MetaStageImportIntentsTest.verifyDiscovery(fixture.runtime);
            assertThat(fixture.sourceAuthority.stagePoll.getIncludeFrozenWrites()).isFalse();
            assertSingleFileLookup(fixture.sourceAuthority);
            assertThat(fixture.sourceAuthority.stageRevision).isEqualTo(9);
        }
    }

    @Test
    void stageOriginalIsResolvedOnceThenCancelledAtItsOwnRevision() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var requests = QueryFileServices.fromMeta(fixture.runtime).stageImports();
            var o = MetaStageImportIntentsTest.original();
            var actor = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
            var source = fixture.sourceAuthority;
            source.stageOriginal = MetaStageImportSubmission.encode(o);
            assertThat(requests.find(o.importId(), "tenant", "alice")).isEmpty();
            assertThat(requests.submit(o, actor).submission()).isEqualTo(o);
            assertSingleFileLookup(source);
            assertThat(source.fileCalls).hasValue(2);
            assertThatThrownBy(() -> requests.find(o.importId(), "other", "alice"))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            assertThatThrownBy(() -> requests.find(o.importId(), "tenant", "other"))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            source.denyFileMutation = true;
            assertThatThrownBy(() -> requests.cancel(o.importId(), "tenant", actor))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            assertThat(source.stageCancelled).isFalse();
            source.denyFileMutation = false;
            var cancelled = requests.cancel(o.importId(), "tenant", actor);
            assertThat(cancelled.cancelRequested()).isTrue();
            assertThat(cancelled.terminal()).isEmpty();
            assertThat(requests.find(o.importId(), "tenant", "alice")).contains(cancelled);
            assertThat(source.fileLookups).hasValue(1);
        }
    }

    @Test
    void fileRegistryRefusalDoesNotResolveButLostDropUsesOnlyItsOriginalReceipt() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var profiles = new MetaStorageProfileRegistry(fixture.runtime);
            var source = fixture.sourceAuthority;
            source.denyFileMutation = true;
            assertThatThrownBy(() -> profiles.unregister("media"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("was refused: PERMISSION_DENIED");
            assertThat(source.fileCalls).hasValue(1);
            assertThat(source.fileLookups).hasValue(0);

            source.denyFileMutation = false;
            source.loseProfileDropReply = true;
            assertThat(profiles.unregister("media")).isTrue();
            assertThat(source.fileCalls).hasValue(2);
            assertSingleFileLookup(source);
        }
    }

    private static void assertSingleFileLookup(SourceAuthorityTaskService source) {
        assertThat(source.fileLookups).hasValue(1);
        assertThat(source.lastFileLookup.getOriginal()).isEqualTo(source.lostFileMutation);
        assertThat(source.lastFileLookup.hasStatusDeadline()).isTrue();
        var cutoff = source.lastFileLookup.getStatusDeadline();
        var original = source.lostFileMutation.getAbsoluteDeadline();
        assertThat(Instant.ofEpochSecond(cutoff.getEpochSecond(), cutoff.getNano()))
                .isBeforeOrEqualTo(Instant.ofEpochSecond(original.getEpochSecond(), original.getNano()));
    }

    @Test
    void metaFileAuthorityDrivesFileAclTenantAndReadWriteGrantLifecycle() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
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
                    "media", StorageType.S3, "bucket", "prefix", "https://s3.example", "us-east-1", Map.of(),
                    Map.of("expected-bucket-owner", "123456789012", "path-style-access", "false")))).isTrue();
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
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            assertThatThrownBy(() -> authority.requireCurrentSubject(claimless, stage))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("original Meta ACL observation");

            // Delay only Worker selection, after ACL checks and before the
            // actual ticket signature. No success audit or new ACL may appear.
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(1);
            var delayedContext = new org.pangrova.file.access.FileSpaceAccessService.FileSpaceAccessContext(
                    "media", Duration.ofMinutes(5), () -> 1_000_000L,
                    () -> {
                        Instant expiry = fixture.sourceAuthority.aclExpiresAt;
                        await().atMost(Duration.ofSeconds(3)).until(() -> !Instant.now().isBefore(expiry));
                        return List.of("http://worker:8080");
                    }, new org.pangrova.file.access.FileGrantAudit(events::add),
                    "file-access-secret", authority);
            var delayed = new org.pangrova.file.access.FileSpaceAccessService(
                    spaces, profiles, accessControl, delayedContext);
            assertThatThrownBy(() -> delayed.grant(claimless, "stages", "lake", "raw", "events",
                    "dir/file.txt", "read"))
                    .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("no longer live");
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
            assertThat(events).hasSize(1);
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(4);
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

    private static MetaTenantMembership tenantReader(Fixture fixture) {
        return new MetaTenantMembership(fixture.runtime.sourceCatalogAuthority(), fixture.runtime::requireTenantReady);
    }

    @Test
    void icebergCatalogJoinsOneSelectedRenewalAndPreservesTheReadDenial() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var source = fixture.sourceAuthority;
            var descriptor = schemaProjection(source, "meta").getCatalogDescriptor("lake").orElseThrow();
            var catalog = new CoordinatorMetaIcebergCatalogAuthority(fixture.runtime, descriptor);
            var actor = new org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor(
                    "tenant-a", "alice");
            source.namespaceFailure = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            var reads = new AtomicInteger();
            source.beforeNamespaceReply = reads::incrementAndGet;
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("iceberg-read-renewal");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var pending = executor.submit(() -> catalog.table(actor, "sales", "orders"));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThat(reads).hasValue(0);
                release.countDown();
                assertThatThrownBy(() -> pending.get(2, TimeUnit.SECONDS)).hasCauseInstanceOf(SecurityException.class);
                assertThat(reads).hasValue(1);
                fixture.runtime.beginDrain();
                assertThatThrownBy(() -> catalog.table(actor, "sales", "orders"))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("live Coordinator");
                assertThat(reads).hasValue(1);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void holdNextRenewal(Fixture fixture, CountDownLatch release) throws InterruptedException {
        var entered = new CountDownLatch(1);
        fixture.coordinator.beforeRenewalReply.set(() -> {
            entered.countDown();
            await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(3))
                    .until(() -> release.getCount() == 0);
        });
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(fixture.runtime.readyLeaseLive()).isFalse();
        assertThatThrownBy(fixture.runtime::requireLive).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void semanticAclRejoinsOnlyTheSelectedRenewalWithoutChangingTheCut() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = catalogReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("semantic-acl-renewal");
            var release = new CountDownLatch(1);
            try {
                var observed = reader.semanticAccess(user, "tenant-a");
                long revision = observed.revision();
                holdNextRenewal(fixture, release);
                var pending = executor.submit(() -> reader.semanticAccess(user, "tenant-a").revision());
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
                release.countDown();
                assertThat(pending.get(2, TimeUnit.SECONDS)).isEqualTo(revision);
                assertThat(observed.revision()).isEqualTo(revision);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void semanticAclDoesNotRefetchAnObservationDuringRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = catalogReader(fixture);
            var reply = new java.util.concurrent.CompletableFuture<Runnable>();
            fixture.sourceAuthority.deliverAcl = reply::complete;
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-acl-after-read");
            var release = new CountDownLatch(1);
            try {
                var pending = executor.submit(() -> reader.read("tenant-a", "alice"));
                var deliver = reply.get(2, TimeUnit.SECONDS);
                holdNextRenewal(fixture, release);
                deliver.run();
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                pending.get(2, TimeUnit.SECONDS).requireLive();
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void existingAnchorJoinsDrainAndDrainingRenewalWithoutReopeningAdmission() throws Exception {
        try (var fixture = new Fixture()) {
            var runtime = fixture.runtime;
            runtime.start(18080);
            var first = runtime.executionAnchorAuthority(8, executionBudget());
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("execution-drain");
            var waiter = ManagedExecutorFactory.newSingleThreadExecutor("execution-authority");
            var entered = new CountDownLatch(1);
            var drainRelease = new CountDownLatch(1);
            var renewRelease = new CountDownLatch(1);
            try {
                fixture.coordinator.beforeDrainReply.set(() -> {
                    entered.countDown();
                    await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(3))
                            .until(() -> drainRelease.getCount() == 0);
                });
                var draining = executor.submit(runtime::beginDrain);
                assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(runtime.registeredLeaseLive()).isFalse();
                var budget = executionBudget();
                var pending = waiter.submit(() -> runtime.executionAnchorAuthority(8, budget));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThatThrownBy(() -> first.requireReady().accept(executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
                drainRelease.countDown();
                draining.get(2, TimeUnit.SECONDS);
                assertThat(pending.get(2, TimeUnit.SECONDS).fence()).isEqualTo(first.fence());

                holdNextRenewal(fixture, renewRelease);
                var current = executionBudget();
                var renewing = waiter.submit(() -> runtime.executionAnchorAuthority(8, current));
                assertThatThrownBy(() -> renewing.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                renewRelease.countDown();
                var confirmed = renewing.get(2, TimeUnit.SECONDS);
                assertThat(confirmed.client()).isSameAs(first.client());
                assertThat(confirmed.fence()).isEqualTo(first.fence());
                assertThatThrownBy(() -> confirmed.requireReady().accept(current))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                drainRelease.countDown();
                renewRelease.countDown();
                executor.shutdownNow();
                waiter.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                assertThat(waiter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void existingJournalStepJoinsConfirmedDrainAndRenewalWithoutReopeningAdmission() throws Exception {
        try (var fixture = new Fixture()) {
            var runtime = fixture.runtime;
            runtime.start(18080);
            var original = runtime.currentProcessFence();
            var drainer = ManagedExecutorFactory.newSingleThreadExecutor("journal-drain");
            var waiter = ManagedExecutorFactory.newSingleThreadExecutor("journal-lease");
            var entered = new CountDownLatch(1);
            var drainRelease = new CountDownLatch(1);
            var renewRelease = new CountDownLatch(1);
            try {
                fixture.coordinator.beforeDrainReply.set(() -> {
                    entered.countDown();
                    await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(3))
                            .until(() -> drainRelease.getCount() == 0);
                });
                var draining = drainer.submit(runtime::beginDrain);
                assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                var originalBudget = executionBudget();
                var existing = waiter.submit(() -> runtime.requireExistingExecutionLease(originalBudget));
                assertThatThrownBy(() -> existing.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThatThrownBy(() -> runtime.requireConfirmedReady(executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
                drainRelease.countDown();
                draining.get(2, TimeUnit.SECONDS);
                existing.get(2, TimeUnit.SECONDS);

                holdNextRenewal(fixture, renewRelease);
                var renewalBudget = executionBudget();
                var renewed = waiter.submit(() -> runtime.requireExistingExecutionLease(renewalBudget));
                assertThatThrownBy(() -> renewed.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                renewRelease.countDown();
                renewed.get(2, TimeUnit.SECONDS);
                assertThat(runtime.currentProcessFence()).isEqualTo(original);
                assertThatThrownBy(() -> runtime.requireConfirmedReady(executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                drainRelease.countDown();
                renewRelease.countDown();
                waiter.shutdownNow();
                drainer.shutdownNow();
                assertThat(waiter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                assertThat(drainer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void existingExecutionClientsJoinRenewalWithoutTransientUnavailability() throws Exception {
        try (var fixture = new Fixture()) {
            var runtime = fixture.runtime;
            runtime.start(18080);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("execution-client-renewal");
            var release = new CountDownLatch(1);
            var nextRelease = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var owners = executor.submit(() -> runtime.executionOwner(8));
                assertThatThrownBy(() -> owners.get(75, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                release.countDown();
                assertThat(owners.get(2, TimeUnit.SECONDS)).isNotNull();
                await().atMost(Duration.ofSeconds(2)).until(runtime::registeredLeaseLive);
                holdNextRenewal(fixture, nextRelease);
                var windows = executor.submit(() -> runtime.taskWindows(8));
                assertThatThrownBy(() -> windows.get(75, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                nextRelease.countDown();
                assertThat(windows.get(2, TimeUnit.SECONDS)).isNotNull();
            } finally {
                release.countDown();
                nextRelease.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void laterResolutionCannotReviveAnUnconfirmedDrainingRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            var runtime = fixture.runtime;
            runtime.start(18080);
            runtime.beginDrain();
            var first = runtime.executionAnchorAuthority(8, executionBudget());
            var waiter = ManagedExecutorFactory.newSingleThreadExecutor("uncertain-drain-renewal");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var shortBudget = Duration.ofMillis(75);
                var limited = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(shortBudget), shortBudget);
                assertThatThrownBy(() -> runtime.executionAnchorAuthority(8, limited))
                        .isInstanceOf(IllegalStateException.class);
                var journalBudget = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(shortBudget), shortBudget);
                assertThatThrownBy(() -> runtime.requireExistingExecutionLease(journalBudget))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("transition wait expired");
                fixture.coordinator.withholdRenewal = true;
                int renewals = fixture.coordinator.renews.get();
                var budget = executionBudget();
                var pending = waiter.submit(() -> runtime.executionAnchorAuthority(8, budget));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                assertThatThrownBy(() -> pending.get(1, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IllegalStateException.class);
                await().atMost(Duration.ofSeconds(2)).until(() -> fixture.coordinator.renewalLookups.get() > 0);
                assertThat(fixture.coordinator.renews).hasValue(renewals);
                assertThatThrownBy(() -> runtime.executionAnchorAuthority(8, executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> runtime.requireExistingExecutionLease(executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
                fixture.coordinator.withholdRenewal = false;
                await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                        .until(runtime::registeredLeaseLive);
                assertThat(runtime.executionAnchorAuthority(8, executionBudget()).fence()).isEqualTo(first.fence());
                assertThatThrownBy(() -> runtime.executionAnchorAuthority(8, limited))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
                runtime.requireExistingExecutionLease(executionBudget());
                assertThatThrownBy(() -> runtime.requireExistingExecutionLease(journalBudget))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class);
                assertThat(runtime.readyLeaseLive()).isFalse();
            } finally {
                fixture.coordinator.withholdRenewal = false;
                release.countDown();
                waiter.shutdownNow();
                assertThat(waiter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void executionAuthorityRetainsTheOriginalFenceAndBudgetAcrossRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            var runtime = fixture.runtime;
            runtime.start(18080);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("execution-renewal");
            var release = new CountDownLatch(1);
            try {
                var first = runtime.executionAnchorAuthority(8, executionBudget());
                holdNextRenewal(fixture, release);
                var shortBudget = Duration.ofMillis(75);
                var limited = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(shortBudget), shortBudget);
                assertThatThrownBy(() -> runtime.executionAnchorAuthority(8, limited))
                        .isInstanceOf(IllegalStateException.class);
                var original = executionBudget();
                var pending = executor.submit(() -> runtime.executionAnchorAuthority(8, original));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                var confirmed = pending.get(2, TimeUnit.SECONDS);
                assertThat(confirmed.fence()).isEqualTo(first.fence());
                assertThat(confirmed.client()).isSameAs(first.client());
                confirmed.requireReady().accept(original);
                assertThatThrownBy(() -> runtime.executionAnchorAuthority(8, limited))
                        .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class, failure ->
                                assertThat(failure.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.DEADLINE_EXCEEDED));
                runtime.beginDrain();
                assertThatThrownBy(() -> confirmed.requireReady().accept(executionBudget()))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void writePublicationRechecksTheOriginalSubjectUnderTheCommitBudget() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var verified = org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant.durable(
                    "tenant-a", 2, () -> { throw new QueryRejectedException("expired admission"); },
                    () -> { throw new AssertionError("No second quota charge"); });
            var authenticated = new java.util.concurrent.atomic.AtomicBoolean(true);
            var guard = new MetaQueryJournalLifecycle.AdmissionGuard(() -> {
                if (!authenticated.get()) throw new SecurityException("Lost original authentication");
            }, verified);
            assertThatThrownBy(guard::run).isInstanceOf(QueryRejectedException.class);
            var limit = Duration.ofSeconds(5);
            var deadline = MetaCallDeadline.absoluteAfter(limit);
            var revision = java.util.OptionalLong.of(1);
            var current = reader.resolve("alice", "tenant-a", revision, deadline,
                    MetaCallDeadline.start(deadline, limit));
            var publish = guard.forPublication(current);
            publish.run();
            assertThat(fixture.sourceAuthority.lastCatalogAcl.getExpectedAuthorizationRevision()).isEqualTo(1);
            authenticated.set(false);
            assertThatThrownBy(publish::run).isInstanceOf(SecurityException.class);
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            fixture.sourceAuthority.catalogAclRevision = 2;
            assertThatThrownBy(() -> reader.resolve("alice", "tenant-a", revision, deadline,
                    MetaCallDeadline.start(deadline, limit))).isInstanceOf(QueryRejectedException.class);
            fixture.sourceAuthority.catalogAclRevision = 1;
            fixture.sourceAuthority.catalogAclTenant = "tenant-b";
            assertThatThrownBy(() -> reader.resolve("alice", "tenant-a", revision, deadline,
                    MetaCallDeadline.start(deadline, limit)))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        }
    }

    @Test
    void tenantReadWaitsOnlyForTheRenewalAlreadyInFlight() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-tenant-before-read");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var pending = executor.submit(() -> reader.resolve("alice", "tenant-a", Duration.ofSeconds(5)));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(0);
                release.countDown();
                var selection = pending.get(2, TimeUnit.SECONDS);
                assertThat(selection.active().tenant()).isEqualTo("tenant-a");
                selection.requireCurrent().run();
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void tenantObservationRechecksTheSameReceiptWithoutAnotherRead() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var reply = new java.util.concurrent.CompletableFuture<Runnable>();
            fixture.sourceAuthority.deliverAcl = reply::complete;
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-tenant-after-read");
            var release = new CountDownLatch(1);
            try {
                var pending = executor.submit(() -> reader.resolve("alice", "tenant-a", Duration.ofSeconds(5)));
                var deliver = reply.get(2, TimeUnit.SECONDS);
                holdNextRenewal(fixture, release);
                deliver.run();
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                var selection = pending.get(2, TimeUnit.SECONDS);
                assertThat(selection.active().principal()).isEqualTo("alice");
                fixture.runtime.beginDrain();
                assertThatThrownBy(selection.requireCurrent()::run).isInstanceOf(QueryRejectedException.class);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void tenantReadCannotOutwaitTheOriginalWorkflowOrDispatchAfterTimeout() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-tenant-timeout");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var pending = executor.submit(() -> reader.resolve("alice", "tenant-a", Duration.ofMillis(200)));
                assertThatThrownBy(() -> pending.get(50, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThatThrownBy(() -> pending.get(1, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(QueryRejectedException.class);
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                release.countDown();
                await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                        .until(fixture.runtime::readyLeaseLive);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(0);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void interruptedTenantReaderPreservesInterruptAndCannotCancelRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-tenant-interrupt");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var waiter = new java.util.concurrent.CompletableFuture<Thread>();
                var pending = executor.submit(() -> {
                    waiter.complete(Thread.currentThread());
                    assertThatThrownBy(() -> reader.resolve("alice", "tenant-a", Duration.ofSeconds(5)))
                            .isInstanceOf(QueryRejectedException.class);
                    return Thread.currentThread().isInterrupted();
                });
                Thread thread = waiter.get(1, TimeUnit.SECONDS);
                assertThatThrownBy(() -> pending.get(50, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                thread.interrupt();
                assertThat(pending.get(1, TimeUnit.SECONDS)).isTrue();
                assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                release.countDown();
                await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                        .until(fixture.runtime::readyLeaseLive);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(0);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void tenantReadDoesNotJoinStatusLookupForAnUnresolvedRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var reader = tenantReader(fixture);
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("meta-tenant-unresolved");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                fixture.coordinator.withholdRenewal = true;
                int renewals = fixture.coordinator.renews.get();
                var pending = executor.submit(() -> reader.resolve("alice", "tenant-a", Duration.ofSeconds(5)));
                assertThatThrownBy(() -> pending.get(50, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                assertThatThrownBy(() -> pending.get(1, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(QueryRejectedException.class);
                await().atMost(Duration.ofSeconds(2)).until(() -> fixture.coordinator.renewalLookups.get() > 0);
                assertThatThrownBy(() -> reader.resolve("alice", "tenant-a", Duration.ofSeconds(5)))
                        .isInstanceOf(QueryRejectedException.class);
                assertThat(fixture.coordinator.renews).hasValue(renewals);
                fixture.coordinator.withholdRenewal = false;
                await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                        .until(fixture.runtime::readyLeaseLive);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(0);
            } finally {
                fixture.coordinator.withholdRenewal = false;
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void newFileAuthorizationJoinsOnePendingRenewalBeforeReadingItsAcl() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var read = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "READ_STAGE", "lake", "raw", "events");
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("file-acl-renewal");
            var release = new CountDownLatch(1);
            try {
                holdNextRenewal(fixture, release);
                var pending = executor.submit(() -> authority.require(user, read));
                assertThatThrownBy(() -> pending.get(75, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(0);
                release.countDown();
                pending.get(2, TimeUnit.SECONDS);
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                release.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void inFlightRenewalFencesFilePublicationUntilTheOriginalReceiptArrives() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var read = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "READ_STAGE", "lake", "raw", "events");
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            try {
                assertThatThrownBy(() -> authority.read(() -> {
                    authority.require(user, read);
                    // Keep the original 200 ms cadence, and hold exactly one
                    // authenticated renewal before its receipt is delivered.
                    fixture.coordinator.beforeRenewalReply.set(() -> {
                        entered.countDown();
                        await().atMost(Duration.ofSeconds(3)).until(() -> release.getCount() == 0);
                    });
                    await().atMost(Duration.ofSeconds(2)).until(() -> entered.getCount() == 0);
                    assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                    assertThatThrownBy(() -> authority.require(user, read))
                            .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class);
                    assertThatThrownBy(() -> new MetaStorageProfileRegistry(fixture.runtime).list())
                            .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                            .hasMessageContaining("hard lease is not Ready");
                    assertThat(fixture.sourceAuthority.fileCalls).hasValue(0);
                    return "grant before renewal";
                })).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                        .hasMessageContaining("no longer live");
                assertThat(entered.getCount()).isZero();
                assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            } finally {
                release.countDown();
            }
            await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                    .until(fixture.runtime::readyLeaseLive);
            authority.read(() -> {
                authority.require(user, read);
                return null;
            });
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
        }
    }

    @Test
    void renewalCannotReopenAFileIssuanceThatObservedLostReadiness() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var check = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "READ_STAGE", "lake", "raw", "events");
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            assertThatThrownBy(() -> authority.read(() -> {
                authority.require(user, check);
                fixture.coordinator.beforeRenewalReply.set(() -> {
                    entered.countDown();
                    await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(3))
                            .until(() -> release.getCount() == 0);
                });
                try {
                    await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                            .until(() -> entered.getCount() == 0);
                    assertThat(fixture.runtime.readyLeaseLive()).isFalse();
                    assertThatThrownBy(() -> authority.activeTenant(user))
                            .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class);
                } finally {
                    release.countDown();
                }
                await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(2))
                        .until(fixture.runtime::readyLeaseLive);
                assertThat(fixture.sourceAuthority.aclExpiresAt).isAfter(Instant.now());
                return "grant after losing readiness";
            })).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("no longer live");
            assertThat(entered.getCount()).isZero();
            assertThat(release.getCount()).isZero();
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            authority.require(user, check);
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
        }
    }

    @Test
    void unavailableFileAclCannotBeFetchedAgainInsideTheSameIssuance() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            fixture.sourceAuthority.catalogAclUnavailableReason = SourceAuthorityUnavailable.Reason.UNAVAILABLE;
            fixture.sourceAuthority.catalogAclUnavailable = true;
            assertThatThrownBy(() -> authority.read(() -> {
                assertThatThrownBy(() -> authority.activeTenant(user))
                        .isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                        .hasMessageContaining("UNAVAILABLE");
                fixture.sourceAuthority.catalogAclUnavailable = false;
                return authority.activeTenant(user);
            })).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("no longer live");
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            assertThat(authority.activeTenant(user)).isEqualTo("tenant-a");
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
        }
    }

    @Test
    void fileIssuancePinsTheOriginalSubjectAndAclUntilTheNextIndependentOperation() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var claimless = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var resolved = new UserIdentity("alice", java.util.Set.of(),
                    Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var read = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "READ_STAGE", "lake", "raw", "events");
            var usage = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "USAGE_STAGE", "lake", "raw", "events");
            authority.read(() -> {
                authority.require(claimless, usage);
                fixture.sourceAuthority.catalogAclRevision = 2;
                fixture.sourceAuthority.catalogAclGrants = List.of();
                authority.read(() -> {
                    authority.require(resolved, read);
                    return null;
                });
                for (var foreign : List.of(
                        new UserIdentity("bob", java.util.Set.of(), Map.of(), Instant.EPOCH),
                        new UserIdentity("alice", java.util.Set.of(),
                                Map.of("tenant_id", "tenant-b"), Instant.EPOCH))) {
                    assertThatThrownBy(() -> authority.require(foreign, read))
                            .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
                }
                return null;
            });
            assertThat(fixture.sourceAuthority.aclReads).hasValue(1);
            assertThatThrownBy(() -> authority.read(() -> {
                authority.require(resolved, read);
                return null;
            })).isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
            fixture.sourceAuthority.catalogAclRevision = 3;
            fixture.sourceAuthority.catalogAclGrants = List.of(
                    catalogGrant(1, "READ_STAGE", "STAGE", "lake", "raw", "events",
                            Instant.now().truncatedTo(ChronoUnit.MICROS)));
            authority.read(() -> {
                authority.require(resolved, read);
                // An explicit tenant lookup did not prove unique membership.
                assertThatThrownBy(() -> authority.require(claimless, read))
                        .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
                return null;
            });
            assertThat(fixture.sourceAuthority.aclReads).hasValue(3);
        }
    }

    @Test
    void expiredFileObservationCannotRefreshInsideIssuanceOrPublishAfterTheFinalCheck() throws Exception {
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var authority = fileReader(fixture);
            var user = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var check = org.pangrova.metastore.client.SourceCatalogAclView.FileCheck.stage(
                    "READ_STAGE", "lake", "raw", "events");
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(1);
            for (boolean recheck : List.of(true, false)) {
                assertThatThrownBy(() -> authority.read(() -> {
                    authority.require(user, check);
                    Instant expiry = fixture.sourceAuthority.aclExpiresAt;
                    await().atMost(Duration.ofSeconds(3)).until(() -> !Instant.now().isBefore(expiry));
                    if (recheck) {
                        authority.require(user, check);
                    }
                    return "expired grant";
                })).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                        .hasMessageContaining("no longer live");
            }
            assertThat(fixture.sourceAuthority.aclReads).hasValue(2);
            fixture.sourceAuthority.aclLifetime = Duration.ofSeconds(4);
            assertThatThrownBy(() -> authority.read(() -> {
                authority.require(user, check);
                fixture.runtime.beginDrain();
                return "draining grant";
            })).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class)
                    .hasMessageContaining("no longer live");
            assertThat(fixture.sourceAuthority.aclReads).hasValue(3);
            assertThat(fixture.runtime.registeredLeaseLive()).isTrue();
            assertThat(fixture.runtime.readyLeaseLive()).isFalse();
        }
    }

    @Test
    void stageSubmitDiscoveryPublicationAndRedemptionEachPinOneMetaAcl() throws Exception {
        var registry = inventoryRegistry(new MetaCatalogDeploymentProjection());
        registry.initialize();
        try (var fixture = new Fixture(CoordinatorMetaRuntime.Tuning.defaults())) {
            fixture.runtime.start(18080);
            var subjects = fileReader(fixture);
            var source = fixture.sourceAuthority;
            source.externalStage = true;
            var stageOnly = source.catalogAclGrants;
            var grants = new ArrayList<>(stageOnly);
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            grants.add(catalogGrant(3, "READ_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, null, now));
            source.catalogAclGrants = List.copyOf(grants);
            var alice = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
            var target = TableControlRecord.builder().tableId(UUID.randomUUID()).name("lake", "raw", "images")
                    .format("lance").formatTableUuid(UUID.randomUUID().toString()).formatLocation("s3://bucket/images")
                    .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                    .provenance(TableControlProvenance.CREATED).catalogIncarnationId("catalog-inc").catalogRevision(7L)
                    .createdAt(now).updatedAt(now).build();
            var tableReads = new AtomicInteger();
            var access = new CoordinatorMetaFileAccessControl(subjects, (AccessControl) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[]{AccessControl.class}, (proxy, method, args) -> {
                        assertThat(method.getName()).isEqualTo("checkCanInsertIntoTable");
                        assertThat(args).containsExactly(alice, "lake", "raw", "images");
                        return null;
                    }));
            var spaces = new MetaFileSpaceRegistry(fixture.runtime);
            var profiles = new MetaStorageProfileRegistry(fixture.runtime);
            var dependencies = new StageImportCurrentAuthority.Dependencies(spaces, profiles, subjects,
                    access, access, id -> {
                        tableReads.incrementAndGet();
                        return Optional.of(target).filter(table -> table.tableId().equals(id));
                    }, access, StageSubjectGuard.FILE_AUTHORITY);
            assertThatThrownBy(() -> subjects.currentStageBase(target, "tenant-a"))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            var stage = new StageImportCurrentAuthority(dependencies, subjects::currentStageBase,
                    registry, "aa".repeat(32), StagePublicationMode.GOVERNED_CONTENT);
            var request = new StageImportRequest(UUID.randomUUID(), SOURCE_FILE_SPACE_ID, target.tableId(),
                    StageSourceSelection.expectedExact(List.of(new StageSourceSelection.Source("a.png", "v1", 7L))));
            var submission = stage.resolve("tenant-a", alice, request);
            assertThat(submission.destination().baseVersion()).isEqualTo(7);
            assertThat(source.stageTarget.getPrincipal()).isEqualTo("alice");
            assertThat(source.stageTarget.getTenant()).isEqualTo("tenant-a");
            assertThat(source.stageTarget.getPhysicalId()).isEqualTo(target.formatTableUuid());
            assertThat(source.stageTarget.getDatasetUri()).isEqualTo(target.formatLocation());
            assertThat(source.stageTarget.getTableUuid().size()).isEqualTo(16);
            assertThat(source.aclReads).hasValue(1);
            var manifest = submission.manifest(now, List.of(new StageImportManifest.Source("a.png", "v1", "e1", 7)));
            assertThat(stage.currentDiscovery(submission)).isEqualTo(alice);
            assertThat(source.aclReads).hasValue(2);
            assertThat(stage.resolveCurrent(manifest, alice).table()).isSameAs(target);
            assertThat(source.aclReads).hasValue(3);
            assertThat(stage.resolveStage(manifest, alice).identity()).isEqualTo(alice);
            assertThat(source.aclReads).hasValue(4);
            source.stageBase = 8;
            assertThat(stage.currentBaseVersion(submission)).isEqualTo(8);
            assertThat(source.aclReads).hasValue(5);
            assertThat(tableReads).hasValue(4);
            var other = new UserIdentity("alice", java.util.Set.of(), Map.of("tenant_id", "tenant-b"), Instant.EPOCH);
            assertThatThrownBy(() -> stage.resolveStage(manifest, other))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            assertThat(source.aclReads).hasValue(5);

            source.catalogAclRevision++;
            source.catalogAclGrants = stageOnly;
            assertThatThrownBy(() -> stage.currentDiscovery(submission))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThatThrownBy(() -> stage.resolveCurrent(manifest, alice))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThatThrownBy(() -> stage.resolveStage(manifest, alice))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThat(source.aclReads).hasValue(8);
            assertThat(tableReads).hasValue(4);
            source.catalogAclRevision++;
            source.catalogAclGrants = List.copyOf(grants);
            verifyStageRequests(source, subjects, stage, request, manifest, alice);
        } finally {
            registry.shutdown();
        }
    }

    private static void verifyStageRequests(SourceAuthorityTaskService source, CoordinatorMetaFileAuthority subjects,
            StageImportCurrentAuthority stage, StageImportRequest request, StageImportManifest manifest,
            UserIdentity alice) {
        var stored = new AtomicReference<StageImportJobStore.Job>();
        var jobs = stagePort(StageImportJobStore.class, (method, args) -> {
            if ("find".equals(method)) {
                assertThat(args).containsExactly(request.importId(), "tenant-a", "alice");
                return Optional.ofNullable(stored.get());
            }
            assertThat(method).isEqualTo("submit");
            assertThat(args[1]).isEqualTo(alice);
            var job = new StageImportJobStore.Job((StageImportJobStore.Submission) args[0],
                    List.of(), Optional.empty(), false, false, Optional.empty());
            assertThat(stored.compareAndSet(null, job)).isTrue();
            return job;
        });
        var imports = stagePort(StageImportStore.class, (method, args) -> {
            // Each durable check normally made by the store must share the
            // same ACL as the profile returned to the admitted Worker.
            var actor = (UserIdentity) args[args.length - 2];
            assertThat(stage.resolveCurrent(manifest, actor).identity()).isEqualTo(alice);
            return switch (method) {
                case "redeem" -> new StageImportAccess.Redemption(manifest, manifest.sources().get(0));
                case "current" -> new StageImportStore.State(manifest, List.of(), List.of(), java.util.Set.of(),
                        Optional.empty(), Optional.empty(), false);
                case "pendingMultipart" -> List.of();
                default -> throw new AssertionError(method);
            };
        });
        var dependencies = new StageImportJobService.Dependencies(jobs, imports,
                stagePort(StageImportJobService.Ownership.class, null), stage,
                stagePort(StageImportJobService.Discovery.class, null),
                stagePort(StageImportJobService.Preparation.class, null),
                stagePort(StageImportJobService.ChildWriter.class, null));
        try (var service = new StageImportJobService(dependencies, 1, StagePublicationMode.GOVERNED_CONTENT, null)) {
            var client = new StageImportsResource(service, subjects::activeTenant, subjects, Optional.empty());
            var claimless = new UserIdentity("alice", java.util.Set.of(), Map.of(), Instant.EPOCH);
            var user = stagePort(ContainerRequestContext.class, (method, args) -> {
                assertThat(method).isEqualTo("getProperty");
                assertThat(args[0]).isEqualTo(AuthenticationFilter.USER_IDENTITY_PROPERTY);
                return claimless;
            });
            int checks = source.aclReads.get();
            var body = org.pangrova.common.json.JsonMapperFactory.create().valueToTree(request);
            try (var accepted = client.submit(body, user)) {
                assertThat(accepted.getStatus()).isEqualTo(202);
                assertThat(stored.get().submission().tenantId()).isEqualTo("tenant-a");
            }
            assertThat(source.lastCatalogAcl.getResolveTenantFromPrincipal()).isTrue();
            assertThat(source.aclReads).hasValue(checks + 1);
            source.catalogAclTenant = "tenant-b";
            var explicit = stagePort(ContainerRequestContext.class, (method, args) -> alice);
            assertThatThrownBy(() -> client.describe(request.importId().toString(), explicit))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            source.catalogAclTenant = "tenant-a";
            var other = stagePort(org.pangrova.file.api.authority.FileSpaceAuthority.class, null);
            var mismatched = new StageImportsResource(service, subjects::activeTenant, other, Optional.empty());
            var worker = new StageImportSourceResource(imports, stage, id -> {
                throw new AssertionError("Route validation cannot read an execution anchor");
            });
            assertThatThrownBy(() -> worker.requireClientBinding(mismatched))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("same publication authority");
            verifyWorkerRedemption(source, stage, manifest, imports, client, user);
        }
    }

    private static void verifyWorkerRedemption(SourceAuthorityTaskService source,
            StageImportCurrentAuthority stage, StageImportManifest manifest, StageImportStore imports,
            StageImportsResource client, ContainerRequestContext user) {
        var now = Instant.now();
        var anchor = new ExecutionAnchor(manifest.executionId(), "owner", "inc", 3, now, now.plusSeconds(30));
        var worker = new StageImportSourceResource(imports, stage, id -> {
            assertThat(id).isEqualTo(anchor.executionId());
            return anchor;
        });
        worker.requireClientBinding(client);
        var scope = new StageImportSourceHttp.Scope(manifest.tenantId(), manifest.principal(), manifest.importId(),
                manifest.sha256(), manifest.sources().get(0).sha256(), manifest.executionId(), "task", "worker",
                "domain", "worker-inc", anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                1, anchor.expiresAt().toEpochMilli(), manifest.publicationMode());
        var request = new StageImportSourceHttp.Request("n".repeat(43), scope, "cc".repeat(32));
        var properties = new java.util.HashMap<String, Object>();
        var uri = stagePort(jakarta.ws.rs.core.UriInfo.class, (method, args) -> "v1/internal/stage-import-source/redeem");
        var context = stagePort(ContainerRequestContext.class, (method, args) -> switch (method) {
            case "getProperty" -> properties.get(args[0]);
            case "setProperty" -> properties.put((String) args[0], args[1]);
            case "getUriInfo" -> uri;
            case "getHeaderString" -> "Bearer stage-fixture";
            default -> throw new AssertionError(method);
        });
        assertThatThrownBy(() -> worker.redeem(request, context)).isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
        try (var authentication = new AuthenticationManager(List.of())) {
            new AuthenticationFilter(authentication, "stage-fixture").filter(context);
        }
        int checks = source.aclReads.get();
        assertThat(worker.redeem(request, context).profile().name()).isEqualTo("media");
        assertThat(source.aclReads).hasValue(checks + 1);
        assertThat(worker.current(request, context).source().relativePath()).isEqualTo("a.png");
        assertThat(source.aclReads).hasValue(checks + 2);
        source.catalogAclRevision++;
        source.catalogAclGrants = List.of();
        assertThatThrownBy(() -> worker.current(request, context))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThatThrownBy(() -> client.describe(manifest.importId().toString(), user))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(source.aclReads).hasValue(checks + 4);
    }

    private static <T> T stagePort(Class<T> contract, java.util.function.BiFunction<String, Object[], Object> call) {
        return contract.cast(Proxy.newProxyInstance(contract.getClassLoader(), new Class<?>[]{contract},
                (proxy, method, args) -> {
                    if (call == null) throw new AssertionError(method);
                    return call.apply(method.getName(), args);
                }));
    }

    private static CoordinatorMetaFileAuthority fileReader(Fixture fixture) {
        installStageGrants(fixture);
        return new CoordinatorMetaFileAuthority(fixture.runtime);
    }

    private static void installStageGrants(Fixture fixture) {
        var source = fixture.sourceAuthority;
        source.catalogAclCatalog = source.catalogAclCatalog.toBuilder()
                .setDescriptorSha256(ByteString.copyFrom(HexFormat.of().parseHex("aa".repeat(32)))).build();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        source.catalogAclGrants = List.of(
                catalogGrant(1, "USAGE_STAGE", "STAGE", "lake", "raw", "events", now),
                catalogGrant(2, "READ_STAGE", "STAGE", "lake", "raw", "events", now));
    }

    private static final java.util.UUID SOURCE_FILE_SPACE_ID =
            java.util.UUID.fromString("01010101-0202-0303-0404-050505050505");

    @Test
    void nonRootConfiguredScopeIsRejectedBeforeOpeningMetaEndpoint() throws Exception {
        try (var fixture = new Fixture()) {
            var invalid = new MetaDeploymentSettings("127.0.0.1", fixture.port, "localhost", CLUSTER, GROUP,
                    "system/not-root/v1".getBytes(StandardCharsets.US_ASCII), 1, 1, 1,
                    fixture.settings.rootCa(), fixture.settings.certificateChain(),
                    fixture.settings.privateKey(), fixture.settings.peerCertificateSha256());
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(invalid.coordinatorIdentity(temporary),
                    COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING, fixture.sqlSessionSettings))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("exact selected initial root route");
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("sqlSessionSettings");
        }
    }

    @Test
    void dedicatedMetaQueryHostRegistersSecuresHttpAndRetiresWithoutJdbc() throws Exception {
        verifyDedicatedMetaHost(false);
    }

    @Test
    void dedicatedMetaQueryCloseFailureRetainsIncarnationUntilAllOwnersExit() throws Exception {
        verifyDedicatedMetaHost(true);
    }

    @Test
    void metaRegistryOwnsQueryPlacementAndRejectsLocalRegistration() throws Exception {
        verifyDedicatedMetaHost(false, owner -> {
            var registry = owner.metaRuntime().workerRegistry();
            assertThat(owner.runningQuery().workerRegistry()).isSameAs(registry);
            var manager = owner.getWorkerManager();
            var current = manager.getActiveWorkers().get(0);
            assertThatThrownBy(() -> manager.registerWorker(current))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("read-only");
            assertThat(manager.getActiveWorkers()).containsExactly(current);
        });
    }

    @Test
    void metaRegistryPreservesWorkerIdentityAcrossManagerRecreation() throws Exception {
        verifyDedicatedMetaHost(false, owner -> {
            var registry = owner.metaRuntime().workerRegistry();
            var current = owner.getWorkerManager().getActiveWorkers().get(0);
            var recovered = new WorkerManager(20_000, 60_000, registry, NATIVE);
            recovered.loadFromRegistry();
            assertThat(recovered.getWorker(current.workerId()).workerExecutionIdentity())
                    .isEqualTo(current.workerExecutionIdentity());
            assertThat(recovered.getActiveWorkers()).extracting(WorkerInfo::workerId)
                    .containsExactly(current.workerId());
        });
    }

    @Test
    void shutdownTerminatesSchedulerExecutor() throws Exception {
        verifyDedicatedMetaHost(false, QueryBootstrapSchedulerExecutorShutdownTest::checkShutdown);
    }

    @Test
    void shutdownClosesTransportAllocator() throws Exception {
        verifyDedicatedMetaHost(false, QueryBootstrapAllocatorCloseTest::checkShutdown);
    }

    @FunctionalInterface
    private interface ReadyHostCheck {
        void verify(CoordinatorBootstrap bootstrap) throws Exception;
    }

    @Test
    void programmaticTenantBootstrapRejectsMissingAuthentication() throws Exception {
        var defaults = CoordinatorBootstrapConfig.withDefaults("coord-tenant-guard", 0);
        var flags = new CoordinatorBootstrapConfig.FeatureFlags(
                false, false, false, false, false, true, false);
        var config = new CoordinatorBootstrapConfig(
                defaults.core(), flags, defaults.query(), defaults.transport(),
                defaults.workerHealth(), null, null);

        try (var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("tenant-auth");
            var bootstrap = new CoordinatorBootstrap(config, ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            assertThatThrownBy(bootstrap::start).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Tenant isolation requires");
            assertThat(Files.exists(ledger)).isFalse();
            assertThat(fixture.coordinator.events).isEmpty();
        }
    }

    @Test
    void programmaticTenantBootstrapRejectsNoOpAuthentication() throws Exception {
        var defaults = CoordinatorBootstrapConfig.withDefaults("coord-tenant-noop", 0);
        var flags = new CoordinatorBootstrapConfig.FeatureFlags(
                false, true, false, false, false, true, false);
        var config = new CoordinatorBootstrapConfig(
                defaults.core(), flags, defaults.query(), defaults.transport(),
                defaults.workerHealth(), CoordinatorBootstrapConfig.SecurityConfig.noop(), null);

        try (var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("tenant-auth");
            var bootstrap = new CoordinatorBootstrap(config, ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            assertThatThrownBy(bootstrap::start).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Tenant isolation requires");
            assertThat(Files.exists(ledger)).isFalse();
            assertThat(fixture.coordinator.events).isEmpty();
        }
    }

    @Test
    void metaQueryHostRejectsNoOpEvenWithAnInternalSecret() throws Exception {
        try (var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("unauthenticated-query");
            var core = new CoordinatorBootstrapConfig.CoreConfig(COORDINATOR_ID, 0,
                    CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                    org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.QUERY, "127.0.0.1");
            var flags = new CoordinatorBootstrapConfig.FeatureFlags(
                    false, true, false, false, false, false, false);
            var security = new CoordinatorBootstrapConfig.SecurityConfig("NOOP", "internal-service-secret", Map.of());
            var bootstrap = new CoordinatorBootstrap(new CoordinatorBootstrapConfig(
                    core, flags, CoordinatorBootstrapConfig.QueryConfig.defaults(),
                    CoordinatorBootstrapConfig.TransportConfig.defaults(),
                    CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), security, null), ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var journal = new FrameObjectProvider();
            bootstrap.configureMetaQueryJournalProvider(OriginalTaskHarness.location(), journal);
            try {
                assertThatThrownBy(bootstrap::start).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("require authentication, tenant isolation and signed peer routing");
                assertThat(bootstrap.isStarted()).isFalse();
                assertThat(bootstrap.getHttpPort()).isEqualTo(-1);
                assertThat(Files.exists(ledger)).isFalse();
                assertThat(fixture.coordinator.events).isEmpty();
                assertThat(journal.closes).hasValue(1);
            } finally {
                bootstrap.shutdown();
            }
            assertThat(journal.closes).hasValue(1);
        }
    }

    @Test
    void missingInternalSecretClosesEnrolledProcessAndStorageWithoutStartingHttp() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("failed-security");
            var config = dedicatedQueryConfig(issuer, Map.of("coordinator.internal-auth-secret", ""));
            var bootstrap = new CoordinatorBootstrap(config, ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var journal = new FrameObjectProvider();
            var frames = OriginalTaskHarness.frameProvider();
            bootstrap.configureMetaQueryJournalProvider(OriginalTaskHarness.location(), journal);
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), frames);
            var starter = ManagedExecutorFactory.newSingleThreadExecutor("meta-coordinator-rejected-security");
            try {
                var started = starter.submit(bootstrap::start);
                var process = enroll(bootstrap, fixture, ledger, started);
                assertThatThrownBy(() -> started.get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("internalAuthSecret is required");
                assertThat(bootstrap.isStarted()).isFalse();
                assertThat(bootstrap.getHttpPort()).isEqualTo(-1);
                assertThat(bootstrap.getClass().getDeclaredFields()).noneMatch(field ->
                        javax.sql.DataSource.class.isAssignableFrom(field.getType()));
                assertThat(fixture.coordinator.events).isEmpty();
                assertThat(journal.closes).hasValue(1);
                assertThat(frames.closes).hasValue(1);
                var successor = ProcessIncarnationStore.open(ledger);
                try {
                    assertThat(successor.isRetired(process)).isTrue();
                } finally {
                    successor.closeAfterDrain(() -> {});
                }
            } finally {
                starter.shutdownNow();
                try {
                    bootstrap.shutdown();
                } finally {
                    assertThat(starter.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }
            }
            assertThat(journal.closes).hasValue(1);
            assertThat(frames.closes).hasValue(1);
        }
    }

    private static ProcessIncarnationStore.Identity enroll(CoordinatorBootstrap bootstrap, MetaAuthorityFixture fixture,
            Path ledger, java.util.concurrent.Future<?> started) throws Exception {
        var process = await().atMost(Duration.ofSeconds(10)).ignoreException(IOException.class).until(() -> {
            if (started.isDone()) {
                started.get();
                throw new AssertionError("Host started without operator enrollment");
            }
            return ProcessIncarnationStore.readPublishedIdentity(ledger);
        }, java.util.Objects::nonNull);
        assertThat(bootstrap.isStarted()).isFalse();
        assertThat(fixture.coordinator.current).isNull();
        fixture.coordinator.enrolledIncarnation = process.incarnationId();
        Files.createFile(fixture.selected.enrollmentReadyDirectory().resolve(process.ownershipDomainId()
                        + "." + process.incarnationId() + "." + fixture.selected.leafSha256() + ".ready"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")));
        return process;
    }

    @Test
    void startCompletesWithMinimalConfig() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            assertThat(bootstrap.isStarted()).isTrue();
            assertThat(bootstrap.getHttpPort()).isGreaterThan(0);
            assertThat(bootstrap.getQueryManager()).isNotNull();
            assertThat(bootstrap.getWorkerManager()).isNotNull();

            bootstrap.shutdown();
        });
    }

    @Test
    void shutdownCompletesWithoutError() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            org.assertj.core.api.Assertions.assertThatCode(bootstrap::shutdown).doesNotThrowAnyException();
            assertThat(bootstrap.isStarted()).isFalse();
        });
    }

    @Test
    void processWaitsForOwnedShutdownToComplete() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            var awaiting = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    bootstrap.awaitShutdown();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            });
            try {
                assertThat(awaiting.isDone()).isFalse();
            } finally {
                bootstrap.shutdown();
            }
            awaiting.get(5, TimeUnit.SECONDS);
            assertThat(awaiting.isDone()).isTrue();
        });
    }

    @Test
    void startThenShutdownIsIdempotent() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            bootstrap.shutdown();

            // Second shutdown should be a no-op
            org.assertj.core.api.Assertions.assertThatCode(bootstrap::shutdown).doesNotThrowAnyException();
            assertThat(bootstrap.isStarted()).isFalse();
        });
    }

    @Test
    void doubleStartThrowsIllegalState() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            try {
                assertThatThrownBy(bootstrap::start)
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                bootstrap.shutdown();
            }
        });
    }

    @Test
    void securityEnabledAuthFilterRejectsUnauthenticatedQueryWhenOAuth2() throws Exception {
        verifyDedicatedMetaHost(false, bootstrap -> {
            try {
                int port = bootstrap.getHttpPort();
                HttpResponse<String> resp = HttpClient.newHttpClient().send(
                        HttpRequest.newBuilder()
                                .uri(URI.create("http://localhost:" + port + "/v1/query/submit"))
                                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SELECT 1\"}"))
                                .header("Content-Type", "application/json")
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                // OAuth2 authenticator rejects requests without a valid token
                assertThat(resp.statusCode()).isEqualTo(401);
            } finally {
                bootstrap.shutdown();
            }
        });
    }

    private void verifyDedicatedMetaHost(boolean failJournalClose) throws Exception {
        verifyDedicatedMetaHost(failJournalClose, host -> assertThat(host.isStarted()).isTrue());
    }

    @Test
    void dedicatedMetaStreamingRegistersAuthenticatedRoutesWithoutJdbc() throws Exception {
        verifyDedicatedMetaHost(false, Map.of("streaming.enabled", "true"), owner -> {
            var endpoint = URI.create("http://127.0.0.1:" + owner.getHttpPort() + "/v1/streaming/cdc/register");
            var request = HttpRequest.newBuilder(endpoint)
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", UUID.randomUUID().toString())
                    .POST(HttpRequest.BodyPublishers.ofString("{\"consumer_id\":\"test\"}"))
                    .build();
            assertThat(HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding())
                    .statusCode()).isEqualTo(401);
        });
    }

    @Test
    void dedicatedMetaEmbeddingStartsWithoutJdbc() throws Exception {
        verifyDedicatedMetaHost(false, Map.of("embedding.enabled", "true"), owner -> {
            assertThat(owner.isStarted()).isTrue();
            assertThat(owner.runningQuery().queryDispatcher()).isNotNull();
        });
    }

    @Test
    void dedicatedMetaGovernanceStartsWithoutJdbc() throws Exception {
        verifyDedicatedMetaHost(false, Map.of("governance.enabled", "true"), owner ->
                assertThat(owner.runningQuery().lineageResource()).isNotNull());
    }

    @Test
    void combinedMetaHostEntersServingWithCatalogAndFrameReadRoutes() throws Exception {
        verifyDedicatedMetaHost(false, Map.of("coordinator.role", "COMBINED"), host -> {
            assertThat(host.isStarted()).isTrue();
            assertThat(host.getQueryManager()).isNotNull();
        });
    }

    private void verifyDedicatedMetaHost(boolean failJournalClose, ReadyHostCheck check) throws Exception {
        verifyDedicatedMetaHost(failJournalClose, Map.of(), check);
    }

    private void verifyDedicatedMetaHost(boolean failJournalClose, Map<String, String> overrides,
            ReadyHostCheck check) throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("admission");
            var config = dedicatedQueryConfig(issuer, overrides);
            var bootstrap = new CoordinatorBootstrap(config, ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var journal = new FrameObjectProvider();
            var frames = OriginalTaskHarness.frameProvider();
            bootstrap.configureMetaQueryJournalProvider(ObjectLocation.forRoot("query-journal", StorageType.S3,
                    "s3://bucket/private/query-journal", "https://fixture.invalid", "region", Map.of(), Map.of()),
                    journal);
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), frames);
            if (config.role().isMaintenance()) {
                var catalog = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                        "https://fixture.invalid", "region", Map.of(), Map.of());
                fixture.coordinator.policyScope = catalog.revisionScopeSha256();
                bootstrap.configureMetaCatalogConfigProvider(catalog, new FrameObjectProvider());
            }
            ProcessIncarnationStore.Identity process;
            var starter = ManagedExecutorFactory.newSingleThreadExecutor("meta-coordinator-start");
            try {
                var started = starter.submit(bootstrap::start);
                process = enroll(bootstrap, fixture, ledger, started);
                started.get(30, TimeUnit.SECONDS);
                assertThat(bootstrap.isStarted()).isTrue();
                assertThat(bootstrap.getClass().getDeclaredFields()).noneMatch(field ->
                        javax.sql.DataSource.class.isAssignableFrom(field.getType()));
                assertThat(bootstrap.metaRuntime().currentProcessFence().getIdentity().getIncarnation())
                        .isEqualTo(process.incarnationId());
                assertThat(bootstrap.getQueryManager()).isNotNull();
                assertThatThrownBy(() -> ProcessIncarnationStore.open(ledger))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owned");
                assertReadyHost(bootstrap, fixture, config, process);
                check.verify(bootstrap);
                if (failJournalClose) {
                    journal.closeFailure = new IllegalStateException("journal owner still closing");
                    for (int attempt = 1; attempt <= 2; attempt++) {
                        assertThatThrownBy(bootstrap::shutdown).isSameAs(journal.closeFailure);
                        assertThat(journal.closes).hasValue(attempt);
                        assertThat(frames.closes).hasValue(1);
                        assertThatThrownBy(() -> ProcessIncarnationStore.open(ledger))
                                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owned");
                    }
                }
            } finally {
                journal.closeFailure = null;
                starter.shutdownNow();
                try {
                    bootstrap.shutdown();
                } finally {
                    assertThat(starter.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }
            }
            assertThat(frames.closes).hasValue(1);
            assertThat(journal.closes).hasValue(failJournalClose ? 3 : 1);
            assertThat(bootstrap.isStarted()).isFalse();
            assertThat(fixture.coordinator.events).containsExactly("register", "markReady", "beginDrain", "retire");
            assertThat(fixture.coordinator.current.getLifecycle())
                    .isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED);
            assertThat(fixture.coordinator.current.getFence().getIdentity().getIncarnation())
                    .isEqualTo(process.incarnationId());
            var successor = ProcessIncarnationStore.open(ledger);
            try {
                assertThat(successor.isRetired(process)).isTrue();
            } finally {
                successor.closeAfterDrain(() -> {});
            }
        }
    }

    private static CoordinatorBootstrapConfig dedicatedQueryConfig(SignedOidcIssuer issuer,
            Map<String, String> overrides) {
        var settings = new java.util.HashMap<>(Map.of(
                "coordinator.id", COORDINATOR_ID,
                "coordinator.port", "0",
                "coordinator.host", "127.0.0.1",
                "coordinator.role", "QUERY",
                "governance.enabled", "false",
                "streaming.enabled", "false",
                "tenant.enabled", "true"));
        settings.putAll(Map.of(
                "security.enabled", "true",
                "security.auth.type", "OAUTH2",
                "security.auth.properties.issuer-uri", issuer.uri(),
                "security.auth.properties.audience", "pangrova",
                "coordinator.internal-auth-secret", "host-test-worker-service-credential",
                "coordinator.query-peer-key", "host-test-peer-credential-separate-from-workers"));
        settings.putAll(overrides);
        return PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(settings));
    }

    @Test
    void configuredObjectRoutesOpenOnceBeforeEnrollmentAndRollbackBorrowersOnFailure() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("route-open-failure");
            var bootstrap = new CoordinatorBootstrap(dedicatedQueryConfig(issuer, Map.of()), ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var journal = ObjectLocation.forRoot("journal", StorageType.S3, "s3://bucket/private/query-journal",
                    "https://fixture.invalid", "region",
                    Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"), Map.of());
            var noCredentials = ObjectLocation.forRoot("catalog", StorageType.S3, "s3://bucket/private/catalog",
                    "https://fixture.invalid", "region", Map.of(), Map.of());
            bootstrap.configureMetaObjectLocations(journal, Optional.of(noCredentials), Optional.empty());
            var frames = OriginalTaskHarness.frameProvider();
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), frames);
            try {
                assertThatThrownBy(bootstrap::start).hasMessageContaining("Incomplete explicit S3 credentials");
                assertThat(Files.exists(ledger)).isFalse();
                assertThat(fixture.coordinator.events).isEmpty();
                assertThat(frames.closes).hasValue(1);
                assertThatThrownBy(bootstrap::start).hasMessageContaining("one-shot");
            } finally {
                bootstrap.shutdown();
            }
            assertThat(frames.closes).hasValue(1);
        }
    }

    @Test
    void dedicatedMetaPreflightFailurePreservesCauseAndClosesIndependentRoutes() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("owner-failure");
            var config = dedicatedQueryConfig(issuer, Map.of("coordinator.ha.ddl-leader-routing", "true"));
            var bootstrap = new CoordinatorBootstrap(config, ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var catalog = new FrameObjectProvider();
            var journal = new FrameObjectProvider();
            var frames = OriginalTaskHarness.frameProvider();
            bootstrap.configureMetaCatalogConfigProvider(OriginalTaskHarness.location(), catalog);
            bootstrap.configureMetaQueryJournalProvider(OriginalTaskHarness.location(), journal);
            bootstrap.configureMetaSourceFrameProvider(OriginalTaskHarness.location(), frames);
            catalog.closeFailure = new IllegalStateException("catalog owner still closing");
            try {
                assertThatThrownBy(bootstrap::start).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Meta query serving excludes dedicated control and storage jobs")
                        .hasSuppressedException(catalog.closeFailure);
                assertThat(Files.exists(ledger)).isFalse();
                assertThat(journal.closes).hasValue(1);
                assertThat(frames.closes).hasValue(1);
                assertThat(catalog.closes).hasValue(1);
                assertThatThrownBy(bootstrap::shutdown).isSameAs(catalog.closeFailure);
            } finally {
                catalog.closeFailure = null;
                bootstrap.shutdown();
            }
            assertThat(catalog.closes).hasValue(3);
            assertThat(journal.closes).hasValue(1);
            assertThat(frames.closes).hasValue(1);
        }
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void dedicatedMetaQueryRejectsControlLeaseBeforeOpeningTheProcessLedger() throws Exception {
        String property = "pangrova.coordination.lease.backend";
        String previous = System.getProperty(property);
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            System.setProperty(property, "jdbc");
            var ledger = temporary.resolve("lease-conflict");
            var bootstrap = new CoordinatorBootstrap(dedicatedQueryConfig(issuer, Map.of()), ledger);
            bootstrap.configureMetaDeployment(fixture.selected);
            bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
            var journal = new FrameObjectProvider();
            bootstrap.configureMetaQueryJournalProvider(OriginalTaskHarness.location(), journal);
            var starter = ManagedExecutorFactory.newSingleThreadExecutor("meta-lease-conflict");
            try {
                var started = starter.submit(bootstrap::start);
                await().atMost(Duration.ofSeconds(10)).until(() -> started.isDone() || Files.exists(ledger));
                assertThat(Files.exists(ledger)).isFalse();
                assertThatThrownBy(() -> started.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("cannot select a control lease backend");
                assertThat(fixture.coordinator.events).isEmpty();
                assertThat(journal.closes).hasValue(1);
            } finally {
                starter.shutdownNow();
                try {
                    bootstrap.shutdown();
                } finally {
                    assertThat(starter.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }
            }
            assertThat(journal.closes).hasValue(1);
        } finally {
            if (previous == null) System.clearProperty(property);
            else System.setProperty(property, previous);
        }
    }

    @Test
    void dedicatedMetaQueryRejectsConflictingOwnersBeforeEnrollment() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new MetaAuthorityFixture()) {
            var ledger = temporary.resolve("conflict");
            for (var conflict : List.of(Map.of("coordinator.role", "COMBINED"),
                    Map.of("coordinator.ha.ddl-leader-routing", "true"),
                    Map.of("coordinator.role", "MAINTENANCE"),
                    Map.of("tenant.enabled", "false"))) {
                var bootstrap = new CoordinatorBootstrap(dedicatedQueryConfig(issuer, conflict), ledger);
                bootstrap.configureMetaDeployment(fixture.selected);
                bootstrap.configureMetaSqlSession(fixture.sqlSessionSettings);
                var journal = new FrameObjectProvider();
                bootstrap.configureMetaQueryJournalProvider(ObjectLocation.forRoot("query-journal", StorageType.S3,
                        "s3://bucket/private/query-journal", "https://fixture.invalid", "region", Map.of(), Map.of()),
                        journal);
                try {
                    assertThatThrownBy(bootstrap::start).as("conflict %s", conflict.keySet())
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta quer");
                    assertThat(bootstrap.isStarted()).isFalse();
                    assertThat(fixture.coordinator.events).isEmpty();
                    assertThat(Files.exists(ledger)).isFalse();
                    assertThat(journal.closes).hasValue(1);
                } finally {
                    bootstrap.shutdown();
                }
                assertThat(journal.closes).hasValue(1);
            }
        }
    }

    private static void assertReadyHost(CoordinatorBootstrap bootstrap, MetaAuthorityFixture fixture,
            CoordinatorBootstrapConfig config, ProcessIncarnationStore.Identity process) throws Exception {
        int port = bootstrap.getHttpPort();
        assertThat(port).isPositive();
        String host = config.coordinatorTransportAdvertisedHost();
        var registration = CoordinatorRegistration.newBuilder()
                .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId(COORDINATOR_ID)
                        .setIncarnation(process.incarnationId()))
                .setHost(host).setHttpPort(port).build();
        var ready = fixture.coordinator.current;
        assertThat(ready.getLifecycle()).isEqualTo(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY);
        assertThat(ready.getFence().getIdentity()).isEqualTo(registration.getIdentity());
        assertThat(ready.getRegistrationSha256()).isEqualTo(registrationSha256(registration));
        assertThat(bootstrap.queryOwnerEndpoint(port)).isEqualTo(
                new QueryOwnerEndpoint(COORDINATOR_ID, process.incarnationId(), host, port));
        assertThat(bootstrap.getWorkerManager().getActiveWorkers()).extracting(WorkerInfo::workerId)
                .containsExactly("worker-a");
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/query/submit"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SELECT 1\"}")).build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding());
        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void enrollmentUsesPublishedProcessAndRequiresAnExactProtectedSignal() throws Exception {
        try (var fixture = new Fixture()) {
            var ledger = temporary.resolve("admission");
            var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(ledger);
            try {
                var id = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
                assertThat(id).isEqualTo(process.identity());
                var selected = fixture.selected;
                assertThat(selected.leafSha256()).isEqualTo(fingerprint(fixture.clientIdentity.certificateChain()));
                var marker = selected.enrollmentReadyDirectory().resolve(id.ownershipDomainId() + "."
                        + id.incarnationId() + "." + selected.leafSha256() + ".ready");
                Files.createFile(marker, java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")));
                Files.writeString(marker, "unexpected content");
                assertThatThrownBy(() -> CoordinatorBootstrap.awaitMetaEnrollment(selected, id))
                        .isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(java.io.IOException.class);
                Files.writeString(marker, "");
                CoordinatorBootstrap.awaitMetaEnrollment(selected, id);
                Thread.currentThread().interrupt();
                try {
                    assertThatThrownBy(() -> CoordinatorBootstrap.awaitMetaEnrollment(selected, id))
                            .isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(InterruptedException.class);
                    assertThat(Thread.currentThread().isInterrupted()).isTrue();
                } finally {
                    Thread.interrupted();
                }
            } finally {
                process.closeAfterDrain(() -> {});
            }
        }
    }

    @Test
    void changingTheCoordinatorLeafAfterSelectionFailsBeforeTheFirstRouteRead() throws Exception {
        try (var fixture = new Fixture()) {
            int before = fixture.root.routeReads.get();
            var replacement = fixture.authority.issue("replacement", "localhost", false);
            Files.copy(replacement.certificateChain(), fixture.settings.certificateChain(),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Files.copy(replacement.privateKey(), fixture.settings.privateKey(),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            assertThatThrownBy(() -> new CoordinatorMetaRuntime(fixture.selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, TUNING, fixture.sqlSessionSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("channel identity differs");
            assertThat(fixture.root.routeReads.get()).isEqualTo(before);
        }
    }

    /** Only the remote authority and TLS credentials. The host opens its own production channels. */
    private class MetaAuthorityFixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final TestTlsAuthority.Identity serverIdentity;
        final TestTlsAuthority.Identity clientIdentity;
        final TestTlsAuthority.Identity issuerIdentity;
        final TestTlsAuthority.Identity providerIdentity;
        final ByteString clientLeaf;
        final MetaSqlSessionSettings sqlSessionSettings;
        final RootService root;
        final CoordinatorService coordinator;
        final WorkerService workers = new WorkerService();
        final SourceAuthorityTaskService sourceAuthority = new SourceAuthorityTaskService();
        final Server server;
        final int port;
        final MetaDeploymentSettings settings;
        final MetaDeploymentSettings.CoordinatorIdentity selected;

        MetaAuthorityFixture() throws Exception {
            this(false);
        }

        MetaAuthorityFixture(boolean catalogWriter) throws Exception {
            this(catalogWriter, false);
        }

        MetaAuthorityFixture(boolean catalogWriter, boolean definitions) throws Exception {
            authority = new TestTlsAuthority(temporary);
            serverIdentity = authority.issue("meta", "localhost", false);
            clientIdentity = authority.issue("coordinator", "localhost", false);
            issuerIdentity = authority.issue("authentication-issuer", "localhost", false);
            providerIdentity = authority.issue("query-journal-provider", "localhost", false);
            var taskWindowIdentity = authority.issue("task-window", "localhost", false);
            sqlSessionSettings = new MetaSqlSessionSettings(issuerIdentity.certificateChain(),
                    issuerIdentity.privateKey(), providerIdentity.certificateChain(),
                    providerIdentity.privateKey(), taskWindowIdentity.certificateChain(),
                    taskWindowIdentity.privateKey());
            clientLeaf = ByteString.copyFrom(HexFormat.of().parseHex(
                    fingerprint(clientIdentity.certificateChain())));
            coordinator = new CoordinatorService(clientLeaf);
            root = new RootService(coordinator);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            var roles = new java.util.HashMap<>(Map.of(
                    fingerprint(clientIdentity.certificateChain()), "coordinator",
                    fingerprint(issuerIdentity.certificateChain()), "authentication-issuer",
                    fingerprint(providerIdentity.certificateChain()), "query-journal-provider",
                    fingerprint(taskWindowIdentity.certificateChain()), "task-window"));
            var writer = catalogWriter ? authority.issue("catalog-config-provider", "localhost", false) : null;
            var semantic = definitions ? authority.issue("semantic-definition-provider", "localhost", false) : null;
            if (semantic != null) {
                String leaf = fingerprint(semantic.certificateChain());
                roles.put(leaf, "semantic-definition-provider");
                sourceAuthority.definitionLeaf = ByteString.copyFrom(HexFormat.of().parseHex(leaf));
            }
            if (writer != null) {
                String leaf = fingerprint(writer.certificateChain());
                roles.put(leaf, "catalog-config-provider");
                sourceAuthority.catalogLeaf = ByteString.copyFrom(HexFormat.of().parseHex(leaf));
            }
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).intercept(new LeafInterceptor(roles))
                    .addService(root).addService(coordinator).addService(workers)
                    .addService(sourceAuthority)
                    .addService(new JournalService(fingerprint(providerIdentity.certificateChain())))
                    .build().start();
            port = server.getPort();
            settings = new MetaDeploymentSettings("127.0.0.1", port, "localhost", CLUSTER, GROUP,
                    "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII), 1, 1, 1,
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain()));
            if (writer == null) {
                selected = settings.coordinatorIdentity(temporary.toRealPath());
            } else {
                var values = PangrovaCoordinatorMainTest.catalogWriterConfig(authority, clientIdentity,
                        issuerIdentity, providerIdentity, writer, temporary.toRealPath());
                if (semantic != null) {
                    values.put("meta.client.semantic-definition-provider.certificate-chain",
                            semantic.certificateChain().toString());
                    values.put("meta.client.semantic-definition-provider.private-key", semantic.privateKey().toString());
                }
                values.put("meta.client.port", Integer.toString(port));
                values.put("meta.client.group-id", HexFormat.of().formatHex(GROUP));
                values.put("meta.client.peer-certificate-sha256", fingerprint(serverIdentity.certificateChain()));
                selected = MetaDeploymentSettings.selectCoordinator(
                        org.pangrova.config.PangrovaConfiguration.fromYaml(values)).orElseThrow();
            }
        }

        @Override
        public void close() throws Exception {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private final class Fixture extends MetaAuthorityFixture {
        final CoordinatorMetaRuntime runtime;

        Fixture() throws Exception {
            this(TUNING);
        }

        Fixture(CoordinatorMetaRuntime.Tuning tuning) throws Exception {
            runtime = new CoordinatorMetaRuntime(selected, COORDINATOR_ID, INCARNATION,
                    "coordinator.example", NATIVE, tuning, sqlSessionSettings);
        }

        @Override
        public void close() throws Exception {
            try {
                runtime.close();
            } finally {
                super.close();
            }
        }
    }

    private static final class RootService extends RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        private final CoordinatorService coordinator;
        private final AtomicInteger routeReads = new AtomicInteger();

        RootService(CoordinatorService coordinator) {
            this.coordinator = coordinator;
        }

        @Override
        public void resolveScopeRoute(ResolveScopeRouteRequest request,
                StreamObserver<ResolveScopeRouteResponse> out) {
            routeReads.incrementAndGet();
            String scope = request.getScopeId().toStringUtf8();
            var member = coordinator.current;
            boolean authorized = switch (scope) {
                case "system/coordinator-registry/v1" -> "coordinator".equals(CLIENT_LEAF.get());
                case "system/worker-registry/v1" -> "coordinator".equals(CLIENT_LEAF.get()) && member != null
                        && member.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY;
                case "system/security-source-publication/v1" -> "authentication-issuer".equals(CLIENT_LEAF.get())
                        || "catalog-config-provider".equals(CLIENT_LEAF.get())
                        || "semantic-definition-provider".equals(CLIENT_LEAF.get());
                case "system/execution-owner/v1" -> "query-journal-provider".equals(CLIENT_LEAF.get())
                        || "task-window".equals(CLIENT_LEAF.get());
                default -> false;
            };
            if (!authorized) {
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
        final AtomicInteger policyReads = new AtomicInteger();
        final AtomicInteger journalReads = new AtomicInteger();
        final AtomicInteger intervalCommits = new AtomicInteger();
        volatile int policyReadsAtReady;
        volatile boolean failJournal;
        volatile boolean resyncJournal;
        volatile CoordinatorCatalogRecord change;
        volatile String policyScope = "18".repeat(32);
        volatile boolean wrongPolicyCommitment;
        volatile boolean changeQualification;
        final AtomicInteger renews = new AtomicInteger();
        final AtomicInteger renewalLookups = new AtomicInteger();
        volatile boolean withholdRenewal;
        final AtomicInteger drainLookups = new AtomicInteger();
        volatile boolean loseDrainReply;
        final AtomicInteger retirementLookups = new AtomicInteger();
        volatile boolean requireOriginalShutdownBudget;
        volatile boolean loseRetirementReply;
        volatile boolean withholdRetirement;
        volatile boolean denyRetirement;
        volatile boolean unavailableRetirement;
        private CoordinatorMembershipMutationRequest lostRequest;
        final AtomicReference<Runnable> beforeDrainReply = new AtomicReference<>();
        final AtomicReference<Runnable> beforeRenewalReply = new AtomicReference<>();
        volatile String enrolledIncarnation = INCARNATION;
        volatile CoordinatorProcessFence predecessor;
        volatile CoordinatorProcessFence registrationPredecessor;
        volatile boolean foreignEnrollment;
        volatile boolean failRegister;
        volatile boolean failBaseline;
        volatile CoordinatorMembershipReceipt current;

        CoordinatorService(ByteString leaf) {
            this.leaf = leaf;
        }

        @Override
        public synchronized void readCoordinatorEnrollment(ReadCoordinatorEnrollmentRequest request,
                StreamObserver<ReadCoordinatorEnrollmentResponse> out) {
            if (request.hasEndpoint()) {
                var lookup = request.getEndpoint();
                var reply = ReadCoordinatorEnrollmentResponse.newBuilder();
                if (current != null && current.getFence().equals(lookup.getRequester())
                        && "remote".equals(lookup.getTarget().getCoordinatorId())
                        && "process-2".equals(lookup.getTarget().getIncarnation())) {
                    var now = Instant.now();
                    var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                            .setActivationVersion(1).setApplied(log(20))
                            .setObservedAt(at(now)).setExpiresAt(request.getAbsoluteDeadline());
                    reply.setEndpoint(CurrentCoordinatorEndpoint.newBuilder().setCut(cut)
                            .setRequester(current.getFence()).setTarget(CoordinatorProcessFence.newBuilder()
                                    .setIdentity(lookup.getTarget()).setGeneration(1).setToken(17))
                            .setHost("remote.example").setHttpPort(8090).setLastProcessedInvalidationId(19)
                            .setTargetCertificateSha256(ByteString.copyFromUtf8("p".repeat(32)))
                            .setTargetEnrollmentRevision(11)
                            .setLastHeartbeatMs(now.minusSeconds(2).toEpochMilli())
                            .setRegisteredAtMs(now.minusSeconds(5).toEpochMilli()));
                } else {
                    reply.setUnavailable(WorkerUnavailable.newBuilder()
                            .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
                }
                out.onNext(reply.build());
                out.onCompleted();
                return;
            }
            var enrollment = CurrentCoordinatorEnrollment.newBuilder().setRoute(request.getRoute())
                    .setIdentity(CoordinatorProcessIdentity.newBuilder()
                            .setCoordinatorId(COORDINATOR_ID).setIncarnation(enrolledIncarnation))
                    .setCertificateSha256(leaf).setEnrollmentRevision(1)
                    .setRootApplied(log(current == null ? 2 : current.getAppliedRevision()))
                    .setObservedAt(at(Instant.now().minusMillis(10)));
            var member = current == null || foreignEnrollment ? predecessor : current.getFence();
            if (member == null) enrollment.setMemberAbsent(CoordinatorMemberAbsent.getDefaultInstance());
            else enrollment.setMemberFence(member);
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
                    registrationPredecessor = request.getRegister().hasExpected()
                            ? request.getRegister().getExpected() : null;
                    if (failRegister || !java.util.Objects.equals(predecessor, registrationPredecessor)) {
                        response.setRejected(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.newBuilder()
                                .setReason(org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.Rejection
                                        .PERMISSION_DENIED));
                        break;
                    }
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                            request.getRegister().getRegistration().getIdentity(),
                            registrationSha256(request.getRegister().getRegistration()),
                            3L, request.getRegister().getLeaseMillis());
                    response.setReceipt(current);
                }
                case MARK_READY -> {
                    policyReadsAtReady = policyReads.get();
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
                case COMMIT_INVALIDATION -> {
                    var expected = request.getCommitInvalidation().getExpected();
                    if (!expected.equals(current.getFence())) {
                        throw io.grpc.Status.PERMISSION_DENIED.asRuntimeException();
                    }
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                            expected.getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    intervalCommits.incrementAndGet();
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
                    Runnable pending = beforeRenewalReply.getAndSet(null);
                    if (pending != null) pending.run();
                    if (withholdRenewal) {
                        out.onError(io.grpc.Status.UNAVAILABLE.asRuntimeException());
                        return;
                    }
                    response.setReceipt(current);
                }
                case BEGIN_DRAIN -> {
                    events.add("beginDrain");
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING,
                            request.getBeginDrain().getExpected().getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    Runnable held = beforeDrainReply.getAndSet(null);
                    if (held != null) held.run();
                    if (loseDrainReply) {
                        lostRequest = request;
                        loseDrainReply = false;
                        out.onError(io.grpc.Status.UNAVAILABLE.asRuntimeException());
                        return;
                    }
                    response.setReceipt(current);
                }
                case RETIRE -> {
                    events.add("retire");
                    if (denyRetirement) {
                        response.setRejected(CoordinatorMembershipOutcome.newBuilder()
                                .setReason(CoordinatorMembershipOutcome.Rejection.PERMISSION_DENIED));
                        break;
                    }
                    if (unavailableRetirement) {
                        lostRequest = request;
                        response.setUnavailable(WorkerUnavailable.newBuilder()
                                .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
                        break;
                    }
                    current = receipt(request, CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED,
                            request.getRetire().getExpected().getIdentity(), current.getRegistrationSha256(),
                            current.getRegistrationRevision(), 0L);
                    if (loseRetirementReply) {
                        lostRequest = request;
                        response.setUnavailable(WorkerUnavailable.newBuilder()
                                .setReason(WorkerUnavailable.Reason.NO_QUORUM));
                    } else {
                        response.setReceipt(current);
                    }
                }
                default -> throw io.grpc.Status.INVALID_ARGUMENT.asRuntimeException();
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public synchronized void resolveCoordinatorMembership(ResolveCoordinatorMembershipRequest request,
                StreamObserver<ResolveCoordinatorMembershipResponse> out) {
            if (request.getOriginal().hasRenew()) renewalLookups.incrementAndGet();
            if (request.getOriginal().hasBeginDrain()) drainLookups.incrementAndGet();
            if (request.getOriginal().hasRetire()) retirementLookups.incrementAndGet();
            if ((request.getOriginal().hasBeginDrain() || request.getOriginal().hasRetire())
                    && requireOriginalShutdownBudget) {
                var status = request.getStatusDeadline();
                var original = lostRequest.getAbsoluteDeadline();
                Instant cutoff = Instant.ofEpochSecond(status.getEpochSecond(), status.getNano());
                if (!lostRequest.equals(request.getOriginal())
                        || cutoff.isAfter(Instant.ofEpochSecond(original.getEpochSecond(), original.getNano()))) {
                    out.onError(io.grpc.Status.INVALID_ARGUMENT.asRuntimeException());
                    return;
                }
            }
            if (current == null || !current.getOperationId().equals(request.getOriginal().getOperationId())
                    || request.getOriginal().hasRenew() && withholdRenewal
                    || request.getOriginal().hasRetire() && withholdRetirement) {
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

        @Override
        public synchronized void readCoordinatorCatalogConfigPolicy(ReadCoordinatorCatalogConfigPolicyRequest request,
                StreamObserver<ReadCoordinatorCatalogConfigPolicyResponse> out) {
            policyReads.incrementAndGet();
            if (current == null || !current.getFence().equals(request.getExpected())) {
                out.onError(io.grpc.Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            var route = request.getRegistryRoute().toBuilder()
                    .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1"));
            var cut = WorkerReadCut.newBuilder().setRoute(route).setGeneration(1).setActivationVersion(1)
                    .setApplied(log(20)).setObservedAt(at(Instant.now().minusMillis(10)))
                    .setExpiresAt(request.getAbsoluteDeadline());
            var policy = new CatalogConfigProviderPolicy(
                    StorageType.S3, policyScope, "private/config");
            var digest = ByteString.copyFrom(HexFormat.of().parseHex(policy.scopeSha256()));
            var commitment = ByteString.copyFrom(HexFormat.of().parseHex(policy.commitment()));
            out.onNext(ReadCoordinatorCatalogConfigPolicyResponse.newBuilder().setPolicy(
                    CoordinatorCatalogConfigPolicy.newBuilder().setProvider(CoordinatorCatalogConfigPolicy.Provider.S3)
                            .setScopeSha256(digest).setKeyPrefix(policy.keyPrefix())
                            .setProviderPolicySha256(wrongPolicyCommitment ? digest : commitment)
                            .setSourceScopePolicySha256(digest).setAcceptanceSha256(digest)
                            .setQualificationSha256(changeQualification ? commitment : digest).setCut(cut)).build());
            out.onCompleted();
        }

        @Override
        public synchronized void readCoordinatorCatalogInvalidation(ReadCoordinatorCatalogInvalidationRequest request,
                StreamObserver<ReadCoordinatorCatalogInvalidationResponse> out) {
            journalReads.incrementAndGet();
            var response = ReadCoordinatorCatalogInvalidationResponse.newBuilder();
            if (failJournal) {
                response.setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM));
            } else if (resyncJournal) {
                resyncJournal = false;
                response.setResyncRequired(org.pangrova.protocol.meta.v1.WorkerResyncRequired.getDefaultInstance());
            } else {
                response.setPage(journalPage(request));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private CoordinatorCatalogInvalidationPage journalPage(ReadCoordinatorCatalogInvalidationRequest request) {
            var route = request.getRegistryRoute().toBuilder()
                    .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1")).build();
            var affected = change;
            var cut = WorkerReadCut.newBuilder().setRoute(route).setGeneration(1).setActivationVersion(1)
                    .setApplied(log(affected == null ? 3 : 20)).setObservedAt(at(Instant.now().minusMillis(10)))
                    .setExpiresAt(request.getAbsoluteDeadline()).build();
            String domain = "PANGROVA-META-CATALOG-INVALIDATION-INTERVAL-V1\0";
            var progress = CoordinatorCatalogInvalidationProgress.newBuilder().setCatalogRoute(route)
                    .setApplied(cut.getApplied()).setGeneration(1).setActivationVersion(1)
                    .setRegistrationRevision(current.getRegistrationRevision())
                    .setRegistrationSha256(current.getRegistrationSha256()).setEventCount(0)
                    .setEventsSha256(emptyDigest(domain, 2));
            var page = CoordinatorCatalogInvalidationPage.newBuilder().setCut(cut)
                    .setCompletedSeal(ByteString.copyFrom(new byte[65]));
            if (affected != null) {
                var position = WorkerWatchPosition.newBuilder().setSequence(1).setProducingLog(log(19)).build();
                progress.setTo(position);
                if (intervalCommits.get() != 0) {
                    progress.setFrom(position);
                } else {
                    var event = catalogEvent(affected, position);
                    var raw = event.getCanonicalEvent();
                    var digest = Sha256Digests.sha256();
                    digest.update(domain.getBytes(StandardCharsets.US_ASCII));
                    digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
                    digest.update(raw.toByteArray());
                    digest.update(new byte[]{0, 1});
                    progress.setEventCount(1).setEventsSha256(ByteString.copyFrom(digest.digest()));
                    page.addEvents(event).addAffectedCatalogs(affected);
                }
            }
            return page.setProgress(progress).build();
        }

        private static CoordinatorCatalogInvalidationRecord catalogEvent(CoordinatorCatalogRecord affected,
                WorkerWatchPosition position) {
            // Independent Rust MATCHED_EVENT envelope, with the materialized descriptor's commitment.
            var prefix = HexFormat.of().parseHex("001d000000000000000001200000000000000013000000600000000000000001"
                    + "0000000000000001000000000000000100000000000000130200086c616b652de59cb0000b"
                    + "636174616c6f672d696e630000000000000007");
            var body = ByteString.copyFrom(prefix).concat(affected.getDescriptorSha256());
            var checksum = Sha256Digests.sha256();
            checksum.update("PANGROVA-META-STORAGE-V1\0".getBytes(StandardCharsets.US_ASCII));
            checksum.update(body.toByteArray());
            return CoordinatorCatalogInvalidationRecord.newBuilder().setPosition(position)
                    .setCatalogName(affected.getCatalogName()).setCatalogIncarnation(affected.getCatalogIncarnation())
                    .setDescriptorRevision(affected.getDescriptorRevision())
                    .setDescriptorSha256(affected.getDescriptorSha256())
                    .setCanonicalEvent(body.concat(ByteString.copyFrom(checksum.digest()))).build();
        }

        private CoordinatorMembershipReceipt receipt(CoordinatorMembershipMutationRequest request,
                CoordinatorMemberLifecycle lifecycle, CoordinatorProcessIdentity identity,
                ByteString registrationSha, long registrationRevision, long leaseMillis) {
            long nextRevision = current == null ? 3 : current.getAppliedRevision() + 1;
            long firstVersion = predecessor == null ? 1 : 2;
            long nextVersion = current == null ? firstVersion : current.getMemberVersion() + 1;
            Instant expiry = lifecycle == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                    || request.hasRenew()
                    ? Instant.now().plusMillis(leaseMillis).truncatedTo(ChronoUnit.MICROS)
                    : current.getExpiresAt() == null ? Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS)
                            : Instant.ofEpochSecond(current.getExpiresAt().getEpochSecond(),
                                    current.getExpiresAt().getNano());
            return CoordinatorMembershipReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(nextRevision).setFence(CoordinatorProcessFence.newBuilder()
                            .setIdentity(identity)
                            .setGeneration(predecessor == null ? 1 : predecessor.getGeneration() + 1)
                            .setToken(predecessor == null ? 1 : predecessor.getToken() + 1))
                    .setLifecycle(lifecycle).setRegistrationSha256(registrationSha)
                    .setRegistrationRevision(registrationRevision).setMemberVersion(nextVersion)
                    .setExpiresAt(at(expiry)).build();
        }
    }

    private static final class WorkerService extends WorkerRegistryServiceGrpc.WorkerRegistryServiceImplBase {
        final AtomicInteger lists = new AtomicInteger();
        final AtomicInteger watches = new AtomicInteger();
        volatile WorkerWatchCursor cursor;
        volatile WorkerMemberObservation listed;
        volatile Instant initialDeadline;
        volatile WorkerWatchEvent change;
        volatile boolean requireList;
        final AtomicInteger deniedLists = new AtomicInteger();
        final AtomicInteger emptyLists = new AtomicInteger();
        final java.util.concurrent.CountDownLatch listEntered = new java.util.concurrent.CountDownLatch(1);
        volatile java.util.concurrent.CountDownLatch blockList;
        final java.util.concurrent.CountDownLatch telemetryEntered = new java.util.concurrent.CountDownLatch(1);
        volatile java.util.concurrent.CountDownLatch blockTelemetry;
        volatile boolean unavailable;
        volatile boolean includeWorker = true;
        volatile WorkerSoftTelemetry softSample;
        final AnchorInstant memberRegisteredAt = at(Instant.now().minusMillis(20).truncatedTo(ChronoUnit.MICROS));
        final AnchorInstant memberExpiry = at(Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MICROS));

        final AtomicInteger telemetryChecks = new AtomicInteger();

        @Override
        public void verifyWorkerTelemetryPeer(VerifyWorkerTelemetryPeerRequest request,
                StreamObserver<VerifyWorkerTelemetryPeerResponse> out) {
            telemetryChecks.incrementAndGet();
            var response = VerifyWorkerTelemetryPeerResponse.newBuilder();
            if (!"coordinator".equals(CLIENT_LEAF.get()) || !request.getOriginalLeafSha256().equals(expectedPeer)
                    || !request.getExpected().equals(listed.getRegistration().getIdentity())) {
                response.setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
            } else {
                var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                        .setActivationVersion(1).setApplied(log(5))
                        .setObservedAt(at(Instant.now().minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline());
                response.setGrant(WorkerTelemetryPeerGrant.newBuilder().setCut(cut).setLease(listed.getLease())
                        .setOriginalLeafSha256(expectedPeer).setRootApplied(log(5)).setRootEnrollmentRevision(3)
                        .setRootAuthorityEpoch(1));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        final AtomicInteger privateReads = new AtomicInteger();
        volatile ByteString expectedPeer;
        volatile CoordinatorProcessFence expectedCaller;
        volatile WorkerUnavailable.Reason privateDenial;
        volatile boolean changedPeerInventory;

        @Override
        public void verifyWorkerPrivatePeer(VerifyWorkerPrivatePeerRequest request,
                StreamObserver<VerifyWorkerPrivatePeerResponse> out) {
            privateReads.incrementAndGet();
            var result = VerifyWorkerPrivatePeerResponse.newBuilder();
            var member = listed;
            if (!"coordinator".equals(CLIENT_LEAF.get()) || !request.getOriginalLeafSha256().equals(expectedPeer)
                    || request.getPurpose() != WorkerPrivatePeerPurpose.WORKER_PRIVATE_PEER_PURPOSE_EXISTING_FILE_CUSTODY
                    || !request.getExpected().equals(member.getRegistration().getIdentity())) {
                result.setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.PERMISSION_DENIED));
            } else if (privateDenial != null) {
                result.setUnavailable(WorkerUnavailable.newBuilder().setReason(privateDenial));
            } else {
                var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                        .setActivationVersion(1).setApplied(log(5))
                        .setObservedAt(at(Instant.now().minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline());
                byte[] inventory = Sha256Digests.sha256().digest(
                        member.getRegistration().getCapabilityInventory().toByteArray());
                if (changedPeerInventory) inventory[0] ^= 1;
                result.setObservation(WorkerPrivatePeerObservation.newBuilder().setCut(cut).setLease(member.getLease())
                        .setCoordinator(expectedCaller).setPurpose(request.getPurpose())
                        .setOriginalLeafSha256(expectedPeer).setRootApplied(log(5)).setRootEnrollmentRevision(3)
                        .setRootAuthorityEpoch(1).setCapabilityInventorySha256(ByteString.copyFrom(inventory)));
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        @Override
        public void readWorkerSoftTelemetry(ReadWorkerSoftTelemetryRequest request,
                StreamObserver<ReadWorkerSoftTelemetryResponse> out) {
            awaitRelease(blockTelemetry, telemetryEntered);
            Instant now = Instant.now();
            var cut = WorkerReadCut.newBuilder().setRoute(request.getRoute()).setGeneration(1)
                    .setActivationVersion(1).setApplied(log(5))
                    .setObservedAt(at(now.minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline()).build();
            var response = ReadWorkerSoftTelemetryResponse.newBuilder();
            var sample = softSample;
            if (sample == null) {
                response.setAbsent(WorkerSoftTelemetryAbsent.newBuilder().setCut(cut)
                        .setWorkerId(request.getWorkerId()));
            } else {
                response.setObservation(WorkerSoftTelemetryObservation.newBuilder().setCut(cut)
                        .setLease(member(now).getLease()).setWorkerId(request.getWorkerId())
                        .setSample(sample));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private static void awaitRelease(java.util.concurrent.CountDownLatch release,
                java.util.concurrent.CountDownLatch entered) {
            if (release == null) return;
            entered.countDown();
            try {
                if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw io.grpc.Status.CANCELLED.asRuntimeException();
            }
        }

        @Override
        public void listWorkers(ListWorkersRequest request, StreamObserver<ListWorkersResponse> out) {
            awaitRelease(blockList, listEntered);
            if (unavailable) {
                deniedLists.incrementAndGet();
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
            if (!includeWorker) listed = null;
            if (includeWorker && listed == null) listed = member(now);
            if (listed != null) {
                page.addMembers(listed);
            } else {
                emptyLists.incrementAndGet();
            }
            var end = request.getAbsoluteDeadline();
            initialDeadline = Instant.ofEpochSecond(end.getEpochSecond(), end.getNano());
            var next = cursor == null ? WorkerWatchCursor.newBuilder().setRoute(request.getRoute())
                    .setGeneration(1).setActivationVersion(1).setApplied(log(5)) : cursor.toBuilder();
            cursor = next.setSealedToken(ByteString.copyFromUtf8("list-" + lists.incrementAndGet())).build();
            page.setCut(cut.toBuilder().setApplied(cursor.getApplied()));
            page.setCompleteWatchCursor(cursor);
            out.onNext(ListWorkersResponse.newBuilder().setPage(page).build());
            out.onCompleted();
        }

        @Override
        public void watchWorkers(WatchWorkersRequest request, StreamObserver<WatchWorkersResponse> out) {
            var response = WatchWorkersResponse.newBuilder();
            if (unavailable) {
                response.setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM));
            } else if (requireList || includeWorker != (listed != null) || !request.getCursor().equals(cursor)) {
                requireList = false;
                response.setResyncRequired(org.pangrova.protocol.meta.v1.WorkerResyncRequired.getDefaultInstance());
            } else {
                var page = WorkerWatchPage.newBuilder().setHasMore(false);
                var next = cursor.toBuilder()
                        .setSealedToken(ByteString.copyFromUtf8("watch-" + watches.incrementAndGet()));
                var event = change;
                if (event != null) {
                    page.addEvents(event);
                    listed = listed.toBuilder().setLease(event.getLease())
                            .setTransportFenced(event.getTransportFenced()).build();
                    next.setAfter(event.getPosition()).setApplied(event.getPosition().getProducingLog());
                    change = null;
                }
                cursor = next.build();
                page.setNext(cursor).setCut(WorkerReadCut.newBuilder().setRoute(request.getRoute())
                        .setGeneration(1).setActivationVersion(1).setApplied(cursor.getApplied())
                        .setObservedAt(at(Instant.now().minusMillis(10))).setExpiresAt(request.getAbsoluteDeadline()));
                response.setPage(page);
            }
            out.onNext(response.build());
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
                    .setCommittedExpiresAt(memberExpiry).build();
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
