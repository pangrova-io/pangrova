package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.server.coordinator.http.enums.QueryPeerOperation;
import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.lifecycle.QueryRegistry;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.query.profiling.QueryProfileService;

import java.time.Instant;
import java.util.List;

/**
 * REST resource serving Web UI API endpoints for query list, query profile,
 * and worker status dashboard.
 *
 * <p>Provides three endpoints:</p>
 * <ul>
 *   <li>{@code GET /api/queries} — submitting principal's active queries</li>
 *   <li>{@code GET /api/queries/{id}/profile} — the submitting principal's query profile</li>
 *   <li>{@code GET /api/workers} — worker status dashboard (health, memory, tasks)</li>
 * </ul>
 */
@Path("/api")
@Produces(MediaType.APPLICATION_JSON)
public final class WebUiResource {

    private static final int MAX_PAGE_SIZE = 200;

    private final QueryManager queryManager;
    private final WorkerManager workerManager;
    private final QueryProfileService queryProfileService;
    private final QueryResource queries;

    /** Exposes local dashboard data and the query peer route for profile requests. */
    public WebUiResource(QueryManager queryManager, WorkerManager workerManager,
                         QueryProfileService queryProfileService, QueryResource queries) {
        this.queryManager = checkNotNull(queryManager, "queryManager must not be null");
        this.workerManager = workerManager;
        this.queryProfileService = queryProfileService;
        this.queries = queries;
    }

    /** Lists active queries submitted by the caller, newest first, as a bounded page. */
    @GET
    @Path("/queries")
    public Response listQueries(
            @QueryParam("pageToken") @DefaultValue("0") int pageToken,
            @QueryParam("pageSize") @DefaultValue("50") int pageSize,
            @Context ContainerRequestContext requestContext) {
        if (pageToken < 0 || pageToken > QueryRegistry.MAX_PAGE_OFFSET) {
            throw new IllegalArgumentException(
                    "pageToken must be between 0 and " + QueryRegistry.MAX_PAGE_OFFSET);
        }
        var access = QueryResource.caller(requestContext).select(queryManager);
        int effectivePageSize = Math.max(1, Math.min(pageSize, MAX_PAGE_SIZE));
        var page = queryManager.pageStateMachines(
                access::permits, pageToken, effectivePageSize);
        List<QuerySummary> summaries = page.entries().stream()
                .map(entry -> toQuerySummary(entry.getKey(), entry.getValue()))
                .toList();
        int nextOffset = pageToken + summaries.size();
        var response = Response.ok(summaries).header("X-Total-Count", page.totalMatches());
        if (nextOffset < page.totalMatches()) {
            response.header("X-Next-Page-Token", nextOffset);
        }
        access.requireCurrent();
        return response.build();
    }

    /** Returns the stored profile for a query, or an error when unavailable. */
    @GET
    @Path("/queries/{queryId}/profile")
    public void getQueryProfile(@PathParam("queryId") String queryId,
            @QueryParam("history") @DefaultValue("false") boolean history,
            @Context ContainerRequestContext requestContext, @Suspended AsyncResponse response) {
        if (queryProfileService == null) {
            response.resume(new WebApplicationException("Profile service not available",
                    Response.Status.SERVICE_UNAVAILABLE));
            return;
        }
        var caller = QueryResource.caller(requestContext);
        var owner = queryManager.getStateMachine(queryId);
        if (!history && owner == null && queries != null && queries.relay(queryId, caller,
                QueryPeerOperation.PROFILE, null, requestContext, response)) {
            return;
        }
        var profile = queryProfileService.getVisibleProfile(queryId, caller.select(queryManager), owner, history);
        if (profile.isEmpty()) {
            response.resume(new NotFoundException("No profile for query: " + queryId));
            return;
        }
        response.resume(Response.ok(profile.orElseThrow()).build());
    }

    /** Lists summaries of all registered workers for the web UI. */
    @GET
    @Path("/workers")
    public Response listWorkers() {
        if (workerManager == null) {
            return Response.ok(List.of()).build();
        }
        List<WorkerSummary> summaries = workerManager.getAllWorkers().stream()
                .map(WebUiResource::toWorkerSummary)
                .toList();
        return Response.ok(summaries).build();
    }

    private static QuerySummary toQuerySummary(String queryId, QueryStateMachine sm) {
        String status = sm.getState().name();
        long durationMs = sm.getDurationMs();
        String user = sm.getTenantId() != null ? sm.getTenantId() : "unknown";
        Instant createdAt = sm.getCreatedAt();
        String error = sm.getError().map(e -> e.message()).orElse(null);
        return new QuerySummary(queryId, status, durationMs, user, createdAt.toString(), error);
    }

    private static WorkerSummary toWorkerSummary(WorkerInfo info) {
        return new WorkerSummary(
                info.workerId(),
                info.host(),
                info.httpPort(),
                info.healthState().name(),
                info.memoryPressure().name(),
                info.availableMemoryBytes(),
                info.inFlightTaskCount(),
                info.cpuUtilization(),
                info.lastHeartbeat().toString());
    }

    /**
     * Query summary for the Web UI query list.
     */
    public record QuerySummary(
            String queryId,
            String status,
            long durationMs,
            String user,
            String createdAt,
            String error) {}

    /**
     * Worker summary for the Web UI worker dashboard.
     */
    public record WorkerSummary(
            String workerId,
            String host,
            int httpPort,
            String healthState,
            String memoryPressure,
            long availableMemoryBytes,
            int inFlightTaskCount,
            double cpuUtilization,
            String lastHeartbeat) {}
}
