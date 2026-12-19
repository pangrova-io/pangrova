package org.pangrova.server.coordinator.http;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.observability.profiling.ProfilerEndpoint;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.query.profiling.QueryProfileService;
import org.pangrova.observability.sdk.tracing.http.TracingHttpFilter;
import org.pangrova.common.lifecycle.HealthCheckEndpoint;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;

import java.util.function.LongSupplier;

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
 * @param metricsProvider       process metrics provider (nullable for standalone tests)
 * @param tenantResolver        tenant resolution for authenticated identities (nullable)
 * @param accessControl         authorization decisions for authenticated identities (nullable)
 * @param lineageResource       optional query lineage lookup endpoint (nullable)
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
        MetadataService metadataService,
        String internalAuthSecret,
        LongSupplier coordinatorEpochSupplier,
        CopySourceReadResource copySourceReadResource,
        org.pangrova.server.coordinator.http.endpoint.file.FileSpaceFilesResource fileSpaceFilesResource,
        MetricsProvider metricsProvider,
        org.pangrova.server.coordinator.http.endpoint.TrainingDatasetsResource trainingDatasetsResource,
        org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource stageImportsResource,
        org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource stageImportSourceResource,
        SqlSessionResource sqlSessionResource,
        org.pangrova.security.tenant.TenantResolver tenantResolver,
        org.pangrova.security.api.authorization.AccessControl accessControl,
        org.pangrova.server.coordinator.http.endpoint.LineageResource lineageResource,
        org.pangrova.server.coordinator.http.endpoint.LanceSnapshotResource lanceSnapshotResource) {

    public CoordinatorHttpServerContext {
        checkNotNull(receiver, "receiver must not be null");
        coordinatorEpochSupplier = coordinatorEpochSupplier == null
                ? () -> 1L
                : coordinatorEpochSupplier;
    }

    /** Minimal dependencies — only receiver, all others null. */
    public static CoordinatorHttpServerContext minimal(TaskStatusReceiver receiver) {
        return new CoordinatorHttpServerContext(
                receiver, null, null, null, null, null, null, null,
                null, null, null, () -> 1L, null, null, null, null,
                null, null, null, null, null, null, null);
    }
}
