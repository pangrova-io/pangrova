package org.pangrova.server.coordinator.http;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerRouting;
import org.pangrova.server.coordinator.http.endpoint.TrainingDatasetsResource;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.observability.profiling.ProfilerEndpoint;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.query.profiling.QueryProfileService;
import org.pangrova.observability.sdk.tracing.http.TracingHttpFilter;
import org.pangrova.common.lifecycle.HealthCheckEndpoint;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;

import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Groups CoordinatorHttpServer dependencies into a single parameter object.
 * Keeps the constructor within the ≤4 param governance limit.
 *
 * @param receiver              task status report receiver (required)
 * @param queryManager          query lifecycle manager (nullable — query endpoints skipped if null)
 * @param tracingHttpFilter     tracing filter for W3C context propagation (nullable)
 * @param authenticationManager authentication chain (nullable — auth filter skipped if null)
 * @param healthCheckEndpoint   health check endpoint (nullable — health endpoint skipped if null)
 * @param workerManager         worker registry for heartbeat processing (nullable)
 * @param profilerEndpoint      query profiling endpoint (nullable)
 * @param cdcHandler            CDC lifecycle manager SPI (nullable)
 * @param coordinatorEpochSupplier current cluster control term published to Workers (never null)
 * @param copySourceReadResource optional COPY source-read endpoint
 * @param fileSpaceFilesResource optional Volume/Stage Files API ticket endpoint
 * @param sqlSessionResource    optional exact durable SQL session endpoint
 * @param trainingDatasetRoutes optional registration of authenticated Dataset endpoints
 * @param metricsProvider       process metrics provider (nullable for standalone tests)
 * @param tenantResolver        tenant resolution for authenticated identities (nullable)
 * @param accessControl         authorization decisions for authenticated identities (nullable)
 * @param governance            authorized lineage and quality observations (nullable)
 * @param lanceSnapshotResource optional Lance snapshot registration endpoint (nullable)
 */
public record CoordinatorHttpServerContext(
        TaskStatusReceiver receiver,
        QueryManager queryManager,
        TracingHttpFilter tracingHttpFilter,
        AuthenticationManager authenticationManager,
        HealthCheckEndpoint healthCheckEndpoint,
        WorkerManager workerManager,
        ProfilerEndpoint profilerEndpoint,
        CdcLifecycleManager cdcHandler,
        QueryProfileService queryProfileService,
        CatalogRoutes catalogs,
        String internalAuthSecret,
        LongSupplier coordinatorEpochSupplier,
        CopySourceReadResource copySourceReadResource,
        org.pangrova.server.coordinator.http.endpoint.file.FileSpaceFilesResource fileSpaceFilesResource,
        MetricsProvider metricsProvider,
        TrainingDatasetRoutes trainingDatasetRoutes,
        org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource stageImportsResource,
        org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource stageImportSourceResource,
        SqlSessionResource sqlSessionResource,
        org.pangrova.security.api.tenant.ActiveTenantResolver tenantResolver,
        org.pangrova.security.api.authorization.AccessControl accessControl,
        GovernanceRoutes governance,
        org.pangrova.server.coordinator.http.endpoint.LanceSnapshotResource lanceSnapshotResource) {

    /** Worker revision lookup and tenant-scoped REST operations have different authority. */
    public record CatalogRoutes(CatalogDeploymentLookup workers,
            org.pangrova.metadata.api.resolution.MetadataService rest) {}

    /** Authenticated reads do not start a scheduler or require an HTTP delivery backend. */
    public record GovernanceRoutes(
            org.pangrova.server.coordinator.http.endpoint.LineageResource lineage,
            org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource measurements) {}

    public CoordinatorHttpServerContext {
        checkNotNull(receiver, "receiver must not be null");
        coordinatorEpochSupplier = coordinatorEpochSupplier == null
                ? () -> 1L
                : coordinatorEpochSupplier;
    }

    /** Registration owns the existing endpoint; only the router can publish it. */
    @FunctionalInterface
    public interface TrainingDatasetRoutes {
        void register(Consumer<TrainingDatasetsResource> install,
                Supplier<QueryOwnerEndpoint> owner, QueryPeerRouting peers);
    }

    /** Preserves the resource's shared response budget and installs peer routing only when configured. */
    public static TrainingDatasetRoutes datasetRoutes(TrainingDatasetsResource resource) {
        return resource == null ? null : (install, owner, peers) ->
                install.accept(peers == null ? resource : resource.withQueryReceipts(owner, peers));
    }

    /** Minimal dependencies — only receiver, all others null. */
    public static CoordinatorHttpServerContext minimal(TaskStatusReceiver receiver) {
        return new CoordinatorHttpServerContext(
                receiver, null, null, null, null, null, null, null,
                null, null, null, () -> 1L, null, null, null, null,
                null, null, null, null, null, null, null);
    }
}
