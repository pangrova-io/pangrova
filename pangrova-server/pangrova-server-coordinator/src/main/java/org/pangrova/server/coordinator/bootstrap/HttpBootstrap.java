package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ClusterNodeType;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.common.exception.BootstrapFailedException;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerRouting;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.observability.noop.UnavailableProfiler;
import org.pangrova.observability.profiling.ProfilerEndpoint;
import org.pangrova.query.profiling.QueryProfileService;
import org.pangrova.observability.sdk.tracing.http.TracingHttpFilter;
import org.pangrova.common.lifecycle.HealthCheckEndpoint;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bootstraps the HTTP server with query, admin, and health endpoints.
 */
final class HttpBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(HttpBootstrap.class);

    private final CoordinatorBootstrapConfig config;
    private final TracingProvider tracingProvider;
    private final AuthenticationManager authenticationManager;
    private final TaskStatusReceiver taskStatusReceiver;
    private final QueryManager queryManager;
    private final org.pangrova.observability.api.metrics.MetricsProvider metricsProvider;
    private final QueryProfileService queryProfileService;
    private final WorkerManager workerManager;
    private final WorkerRegistry workerRegistry;
    private final CdcLifecycleManager cdcLifecycleManager;
    private final CoordinatorBootstrap coordinatorBootstrap;
    private final CatalogDeploymentLookup catalogDeployments;
    private final org.pangrova.server.coordinator.http.endpoint.TrainingDatasetsResource trainingDatasetsResource;
    private final SqlSessionResource sqlSessionResource;
    private final org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource stageImportsResource;
    private final org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource
            stageImportSourceResource;
    private final org.pangrova.security.api.tenant.ActiveTenantResolver tenantResolver;
    private final org.pangrova.security.api.authorization.AccessControl accessControl;
    private final CoordinatorHttpServerContext.GovernanceRoutes governance;
    private final org.pangrova.server.coordinator.http.endpoint.LanceSnapshotResource lanceSnapshotResource;

    private CoordinatorHttpServer httpServer;
    private QueryPeerRouting queryPeers;

    HttpBootstrap(CoordinatorBootstrapConfig config,
                  TracingProvider tracingProvider,
                  AuthenticationManager authenticationManager,
                  TaskStatusReceiver taskStatusReceiver,
                  QueryBootstrap queryBootstrap,
                  WorkerManager workerManager,
                  CdcLifecycleManager cdcLifecycleManager,
                  CoordinatorBootstrap coordinatorBootstrap,
                  CatalogDeploymentLookup catalogDeployments) {
        this.config = config;
        this.tracingProvider = tracingProvider;
        this.authenticationManager = authenticationManager;
        this.taskStatusReceiver = taskStatusReceiver;
        this.queryManager = queryBootstrap.queryManager();
        this.metricsProvider = queryBootstrap.metricsProvider();
        this.queryProfileService = queryBootstrap.queryAuditServices().profileService();
        this.workerManager = workerManager;
        // Reuse the selected authority; private custody must not reconstruct a backend.
        this.workerRegistry = queryBootstrap.workerRegistry();
        this.cdcLifecycleManager = cdcLifecycleManager;
        this.coordinatorBootstrap = coordinatorBootstrap;
        this.catalogDeployments = catalogDeployments;
        this.trainingDatasetsResource = queryBootstrap.trainingDatasetsResource();
        this.sqlSessionResource = queryBootstrap.sqlSessionResource(authenticationManager);
        this.stageImportsResource = queryBootstrap.stageImportsResource();
        this.stageImportSourceResource = queryBootstrap.stageImportSourceResource();
        this.tenantResolver = queryBootstrap.tenantResolver();
        this.accessControl = queryBootstrap.accessControl();
        this.governance = new CoordinatorHttpServerContext.GovernanceRoutes(
                queryBootstrap.lineageResource(), queryBootstrap.qualityMeasurementResource());
        this.lanceSnapshotResource = new org.pangrova.server.coordinator.http.endpoint.LanceSnapshotResource(
                user -> new MetaLanceSnapshotRegistry(coordinatorBootstrap.metaRuntime(),
                        tenantResolver.requireActiveTenant(user), user.principal()));
    }

    int bind() {
        try {
            TracingHttpFilter tracingFilter = buildTracingFilter();
            HealthCheckEndpoint healthEndpoint = buildHealthEndpoint();
            ProfilerEndpoint profilerEndpoint = buildProfilerEndpoint();
            var httpDeps = new CoordinatorHttpServerContext(
                    taskStatusReceiver, queryManager, tracingFilter,
                    authenticationManager, healthEndpoint, workerManager,
                    profilerEndpoint, cdcLifecycleManager, queryProfileService,
                    new CoordinatorHttpServerContext.CatalogRoutes(catalogDeployments, coordinatorBootstrap.restCatalog()),
                    config.internalAuthSecret(),
                    coordinatorBootstrap::currentCoordinatorEpoch,
                    coordinatorBootstrap.copySourceReadResource(),
                    coordinatorBootstrap.fileSpaceFilesResource(), metricsProvider,
                    CoordinatorHttpServerContext.datasetRoutes(trainingDatasetsResource),
                    stageImportsResource, stageImportSourceResource, sqlSessionResource,
                    tenantResolver, accessControl, governance, lanceSnapshotResource);
            String peerKey = config.securityConfig() == null ? null : config.securityConfig().queryPeerKey();
            if (peerKey != null) {
                queryPeers = new QueryPeerRouting(peerKey);
            }
            httpServer = new CoordinatorHttpServer(
                    new java.net.InetSocketAddress(config.httpHost(), config.httpPort()), httpDeps,
                    coordinatorBootstrap::queryOwnerEndpoint, queryPeers,
                    config.transport().fileCustodyPeerRoster().map(path -> {
                        if (authenticationManager == null || config.internalAuthSecret() == null
                                || config.internalAuthSecret().isBlank()
                                || !(workerRegistry instanceof MetaWorkerRegistry)) {
                            throw new IllegalStateException("Private tasks require authenticated Meta membership");
                        }
                        var roster = OrdinaryFileDeployment.readRoster(path);
                        coordinatorBootstrap.enrollDatasetWorkers(roster);
                        var control = OrdinaryFileDeployment.services(roster, config.transport().shuffleTls(),
                                workerRegistry, config.workerHealth(),
                                coordinatorBootstrap.datasetFileExchange(),
                                coordinatorBootstrap.historyProof(),
                                coordinatorBootstrap.originalPaimonReadExchange(),
                                coordinatorBootstrap.originalIcebergReadExchange(),
                                coordinatorBootstrap.generationMultipart(),
                                coordinatorBootstrap.externalIcebergProof());
                        // Only an explicit separate observer role is exposed on the existing mTLS listener.
                        var original=roster.indexReferenceObserver()
                                ? control.withIndexReferenceObserver(coordinatorBootstrap.indexSnapshotReferenceObserver())
                                : control;
                        return coordinatorBootstrap.nativeSlotObserver().map(original::withManagedNativeObserver).orElse(original);
                    }));
            httpServer.bind();
            return httpServer.getPort();
        } catch (Exception e) {
            throw new BootstrapFailedException("HTTP bind", e);
        }
    }

    void start() {
        try {
            httpServer.start();
            LOG.info("Phase: HTTP — listening on port {}", httpServer.getPort());
        } catch (Exception e) {
            throw new BootstrapFailedException("HTTP", e);
        }
    }

    void shutdown() {
        ResourceCloser.closeAll(null, () -> CoordinatorShutdownSequence.stopHttp(httpServer),
                ResourceCloser.present(queryPeers, QueryPeerRouting::close));
    }

    private TracingHttpFilter buildTracingFilter() {
        return new TracingHttpFilter(tracingProvider);
    }

    private HealthCheckEndpoint buildHealthEndpoint() {
        return new HealthCheckEndpoint(
                ClusterNodeType.COORDINATOR,
                new CoordinatorHealthConditions(coordinatorBootstrap));
    }

    private static ProfilerEndpoint buildProfilerEndpoint() {
        return new ProfilerEndpoint(new UnavailableProfiler());
    }

    CoordinatorHttpServer httpServer() { return httpServer; }
}
