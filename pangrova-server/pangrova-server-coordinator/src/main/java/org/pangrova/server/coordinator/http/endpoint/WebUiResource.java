package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.server.coordinator.http.enums.QueryPeerOperation;
import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.GET;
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
import org.pangrova.common.client.error.ErrorDetail;

import java.time.Instant;
import java.util.List;
import java.util.Map;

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
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(new ErrorDetail("BAD_REQUEST", null,
                            "pageToken must be between 0 and " + QueryRegistry.MAX_PAGE_OFFSET))
                    .build();
        }
        String principal = AuthenticationFilter.queryPrincipal(requestContext);
        int effectivePageSize = Math.max(1, Math.min(pageSize, MAX_PAGE_SIZE));
        var page = queryManager.pageStateMachines(
                state -> state.isOwnedBy(principal), pageToken, effectivePageSize);
        List<QuerySummary> summaries = page.entries().stream()
                .map(entry -> toQuerySummary(entry.getKey(), entry.getValue()))
                .toList();
        int nextOffset = pageToken + summaries.size();
        var response = Response.ok(summaries).header("X-Total-Count", page.totalMatches());
        if (nextOffset < page.totalMatches()) {
            response.header("X-Next-Page-Token", nextOffset);
        }
        return response.build();
    }

    /** Returns the stored profile for a query, or an error when unavailable. */
    @GET
    @Path("/queries/{queryId}/profile")
    public void getQueryProfile(@PathParam("queryId") String queryId,
            @QueryParam("history") @DefaultValue("false") boolean history,
            @Context ContainerRequestContext requestContext, @Suspended AsyncResponse response) {
        if (queryProfileService == null) {
            response.resume(Response.status(Response.Status.SERVICE_UNAVAILABLE)
                    .entity(Map.of("error", "Profile service not available"))
                    .build());
            return;
        }
        String principal = AuthenticationFilter.queryPrincipal(requestContext);
        var owner = queryManager.getStateMachine(queryId);
        if (!history && owner == null && queries != null && queries.relay(queryId, principal,
                QueryPeerOperation.PROFILE, null, requestContext, response)) {
            return;
        }
        response.resume(queryProfileService.getVisibleProfile(queryId, principal, owner, history)
                .map(profile -> Response.ok(profile).build()).orElseGet(() -> profileNotFound(queryId)));
    }

    private static Response profileNotFound(String queryId) {
        return Response.status(Response.Status.NOT_FOUND)
                .entity(Map.of("error", "No profile for query: " + queryId))
                .build();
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
