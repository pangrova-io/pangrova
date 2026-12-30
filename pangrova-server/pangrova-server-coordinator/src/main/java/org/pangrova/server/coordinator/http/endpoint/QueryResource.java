package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.query.api.enums.QueryState;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.server.coordinator.http.request.QueryStatusWaits;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.observability.profiling.ProfilerEndpoint;
import org.pangrova.query.profiling.QueryProfileService;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.query.QueryStats;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerRouting.Observation;
import org.pangrova.server.coordinator.http.enums.QueryPeerOperation;

import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.Optional;
import java.util.UUID;

/**
 * JAX-RS resource for query lifecycle operations.
 * Delegates to {@link QueryManager} and {@link ProfilerEndpoint}.
 *
 * <p>Responses use the shared HTTP client DTOs.</p>
 */
@Path("/v1/query")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public final class QueryResource {
    private final ExecutionTraceContextFactory traceContexts;

    private static final int HTTP_STATUS_ACCEPTED = 202;
    private static final int OBSERVER_UUID_LENGTH = 36;

    private final QueryManager queryManager;
    private final ProfilerEndpoint profilerEndpoint;
    private final QueryProfileService queryProfileService;
    private final QueryStatusWaits statusWaits;
    private final Supplier<QueryOwnerEndpoint> ownerEndpoint;
    private final QueryPeerRouting queryPeers;

    /** Creates a resource wiring query lifecycle, profiling, and idempotency components. */
    public QueryResource(QueryManager queryManager, ProfilerEndpoint profilerEndpoint,
                         QueryProfileService queryProfileService,
                         ExecutionTraceContextFactory traceContexts, QueryStatusWaits statusWaits,
                         Supplier<QueryOwnerEndpoint> ownerEndpoint, QueryPeerRouting queryPeers) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.queryManager = checkNotNull(queryManager, "queryManager must not be null");
        this.profilerEndpoint = profilerEndpoint;
        this.queryProfileService = queryProfileService;
        this.statusWaits = java.util.Objects.requireNonNull(statusWaits, "statusWaits");
        this.ownerEndpoint = java.util.Objects.requireNonNull(ownerEndpoint, "ownerEndpoint");
        this.queryPeers = queryPeers;
    }

    /** Submits a new query, deduplicating retries when an Idempotency-Key is supplied. */
    @POST
    @Path("/submit")
    public void submitQuery(SubmitQueryRequest request, @Context ContainerRequestContext requestContext,
            @Suspended AsyncResponse response) {
        var identity = extractUserIdentity(requestContext);
        var submission = submit(request, requestContext,
                requestContext == null ? null : requestContext.getHeaderString("Idempotency-Key"),
                UUID.randomUUID().toString());
        submission.thenApply(result -> QueryResponseMapper.submission(
                        bindReceiptEndpoint(result, identity.principal())))
                .whenComplete((result, failure) -> {
                    if (failure == null) response.resume(Response.ok(result).build());
                    else response.resume(unwrap(failure));
                });
    }

    private java.util.concurrent.CompletionStage<QuerySubmissionResult> submit(SubmitQueryRequest request,
            ContainerRequestContext requestContext, String key, String queryId) {
        validateSubmitRequest(request);
        UserIdentity identity = extractUserIdentity(requestContext);
        if (identity == null || identity.principal() == null || identity.principal().isBlank()) {
            throw new AuthenticationRequiredException("Query submission requires a principal");
        }
        var sqlSession = request.sqlSession() == null ? null
                : new SqlSessionState.Selection(request.sqlSession().uuid(), request.sqlSession().revision());
        if (sqlSession != null) SqlSessionIdempotencyKeys.requireValid(key);
        QueryOwnerEndpoint localOwner = ownerEndpoint.get();
        if (queryPeers != null) {
            localOwner = queryPeers.issue(localOwner, queryId, identity.principal());
        }
        boolean explicitKey = key != null && !key.isBlank();
        String keyDigest = explicitKey
                ? QueryRequestFingerprint.keyDigest(key) : QueryRequestFingerprint.freshKeyDigest(queryId);
        var acceptance = new QueryAcceptanceRequest(identity.principal(),
                keyDigest, QueryRequestFingerprint.request(request), localOwner, explicitKey);
        QuerySession session = new QuerySession(
                queryId, request.sessionProperties(), identity, null, Optional.empty(), traceContexts.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return sqlSession == null
                ? queryManager.submitAuthenticatedQueryAsync(queryId, request.query(), session, acceptance,
                        foregroundProof(requestContext, queryId, acceptance, null))
                : queryManager.submitSessionQueryAsync(queryId, request.query(), session, acceptance, sqlSession,
                        foregroundProof(requestContext, queryId, acceptance, sqlSession));
    }

    /** Use the same admission, query owner, journal and dispatch as an explicit SQL session. */
    public void submitCatalogDdl(ContainerRequestContext context, SqlSessionResource sessions,
            String tenant, String sql) {
        var id = UUID.randomUUID().toString();
        sessions.withCatalogSession(context, tenant, id, selection -> {
            var selected = new org.pangrova.common.client.query.SqlSessionSelection(
                    selection.sessionId(), selection.revision());
            var request = new SubmitQueryRequest(sql, java.util.Map.of(), selected);
            var access = caller(context).select(queryManager);
            var completed = submit(request, context, UUID.randomUUID().toString(), id).thenCompose(receipt -> {
                if (!id.equals(receipt.queryId())) throw new SecurityException("Catalog query identity changed");
                var owner = queryManager.getStateMachine(id);
                if (owner == null || !access.permits(owner) || !tenant.equals(owner.getTenantId())) {
                    throw new SecurityException("Catalog execution is not available to this tenant");
                }
                return owner.terminalStateReady();
            });
            try {
                var result = completed.toCompletableFuture().get(60, java.util.concurrent.TimeUnit.SECONDS);
                access.requireCurrent();
                if (result != QueryState.FINISHED) {
                    throw new IllegalStateException("Catalog DDL did not commit");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while resolving catalog DDL", interrupted);
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unknown) {
                throw new IllegalStateException("Catalog DDL outcome unconfirmed for " + id, unknown);
            }
        });
    }

    /** A replay receipt keeps the original query id, so its peer ticket must bind that id too. */
    QuerySubmissionResult bindReceiptEndpoint(QuerySubmissionResult result, String principal) {
        if (queryPeers == null) return result;
        var endpoint = result.ownerEndpoint() == null ? ownerEndpoint.get() : result.ownerEndpoint();
        var unbound = new QueryOwnerEndpoint(endpoint.coordinatorId(), endpoint.incarnation(),
                endpoint.host(), endpoint.port());
        return new QuerySubmissionResult(result.queryId(), result.state(), result.resultDisposition(),
                result.resultEndpoint(), result.columnNames(), result.branchSelection(),
                queryPeers.issue(unbound, result.queryId(), principal));
    }

    private static Optional<ForegroundAuthenticationProof> foregroundProof(ContainerRequestContext context,
            String queryId, QueryAcceptanceRequest acceptance, SqlSessionState.Selection selection) {
        Object proof = context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY);
        if (!(proof instanceof ForegroundAuthenticationProof issued)) {
            return Optional.empty();
        }
        var revision = Optional.ofNullable(selection).map(value ->
                new ForegroundAuthenticationProof.ForegroundSessionRevision(value.sessionId(), value.revision()));
        issued.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(queryId, acceptance.principal(),
                revision, acceptance.requestFingerprint()));
        return Optional.of(issued);
    }

    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    }

    private static UserIdentity extractUserIdentity(ContainerRequestContext ctx) {
        if (ctx == null) {
            return null;
        }
        Object prop = ctx.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        return (prop instanceof UserIdentity uid) ? uid : null;
    }

    /** Only the verified request identity or a signed peer command supplies this constraint. */
    record Caller(String principal, String tenantClaim) {
        QueryAccess select(QueryManager manager) {
            return manager.readAccess(principal, tenantClaim);
        }
    }

    static Caller caller(ContainerRequestContext request) {
        var user = extractUserIdentity(request);
        return user == null ? new Caller(null, null) : new Caller(user.principal(), user.attributes().get("tenant_id"));
    }

    /** Reads the owner projection or suspends an observer until its selected event or deadline. */
    @GET
    @Path("/{queryId}/state")
    public void getQueryState(@PathParam("queryId") String queryId,
                              @QueryParam("afterVersion") @DefaultValue("-1") long afterVersion,
                              @QueryParam("waitMs") @DefaultValue("0") long waitMillis,
                              @QueryParam("until") @DefaultValue("NEXT_VERSION") QueryWaitTarget target,
                              @QueryParam("history") @DefaultValue("false") boolean history,
                              @HeaderParam("X-Pangrova-Query-Observer") String observer,
                              @Context ContainerRequestContext requestContext,
                              @Suspended AsyncResponse response) {
        var observation = new Observation(afterVersion, waitMillis, target, observer);
        validateObservation(observation, history);
        var caller = caller(requestContext);
        QueryStateMachine owner = queryManager.getStateMachine(queryId);
        if (history) {
            var identity = extractUserIdentity(requestContext);
            response.resume(identity == null || owner != null && !owner.isOwnedBy(identity.principal())
                    ? queryNotFound(queryId) : historicalStatus(queryId, identity));
            return;
        }
        if (owner == null
                && relay(queryId, caller, QueryPeerOperation.STATE, observation, requestContext, response)) {
            return;
        }
        observe(queryId, caller, observation, owner, response);
    }

    /** Returns the original authenticated receipt outcome after durable physical retirement. */
    @GET
    @Path("/{queryId}/receipt-recovery")
    public Response recoverReceipt(@PathParam("queryId") String queryId,
            @HeaderParam(QueryOwnerEndpoint.ROUTE_HEADER) String ticket,
            @Context ContainerRequestContext requestContext) {
        UserIdentity identity = extractUserIdentity(requestContext);
        if (identity == null || queryPeers == null
                || !queryPeers.authenticatesReceipt(ticket, queryId, identity.principal())) {
            return queryNotFound(queryId);
        }
        var recovery = queryManager.recoverReceipt(queryId, identity.principal(), ticket,
                identity.attributes().get("tenant_id"));
        if (recovery.isEmpty()) return queryNotFound(queryId);
        var receipt = recovery.orElseThrow();
        if (receipt.pending()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE)
                    .entity(new ErrorDetail("QUERY_RECOVERY_PENDING", null, "Query retirement is still pending"))
                    .build();
        }
        var outcome = receipt.outcome();
        return Response.ok(QueryStatusResponse.recovered(queryId, receipt.terminalState(),
                QueryResponseMapper.failure(outcome.error()), outcome.resultDisposition(),
                QueryResponseMapper.branchSelection(outcome.branchSelection()))).build();
    }

    private static void validateObservation(Observation observation, boolean history) {
        long afterVersion = observation.afterVersion();
        long waitMillis = observation.waitMillis();
        String observer = observation.observer();
        if (afterVersion < -1 || waitMillis < 0 || waitMillis > QueryStatusResponse.MAX_WAIT_MILLIS
                || observation.target() == null
                || (waitMillis > 0 && (afterVersion < 0 || observer == null
                        || observer.length() != OBSERVER_UUID_LENGTH))
                || (history && (afterVersion != -1 || waitMillis != 0
                        || observation.target() != QueryWaitTarget.NEXT_VERSION))) {
            throw new IllegalArgumentException("Invalid query status wait parameters");
        }
    }

    void observeLocal(String queryId, Caller caller, Observation observation, AsyncResponse response) {
        validateObservation(observation, false);
        observe(queryId, caller, observation, queryManager.getStateMachine(queryId), response);
    }

    private void observe(String queryId, Caller caller, Observation observation, QueryStateMachine owner,
            AsyncResponse response) {
        if (owner == null) {
            response.resume(observation.afterVersion() >= 0 ? ownerUnavailable() : queryNotFound(queryId));
            return;
        }
        var access = caller.select(queryManager);
        if (!access.permits(owner)) {
            response.resume(queryNotFound(queryId));
            return;
        }
        var current = queryManager.observeOwnerStatus(queryId, owner);
        access.requireCurrent();
        if (observation.waitMillis() == 0 || current.reaches(observation.target(), observation.afterVersion())) {
            response.resume(statusResponse(queryId, current, owner, access));
            return;
        }
        // QueryStatusWaits renders on the HTTP executor or timeout handler, outside the state transition.
        statusWaits.suspend(queryId, access.principal(), observation.observer(), owner, observation.target(),
                observation.afterVersion(), observation.waitMillis(), response,
                status -> statusResponse(queryId, status, owner, caller.select(queryManager)));
    }

    boolean relay(String queryId, Caller caller, QueryPeerOperation operation, Observation observation,
            ContainerRequestContext requestContext, AsyncResponse response) {
        if (queryPeers == null || caller.principal() == null) return false;
        String ticket = requestContext.getHeaderString(QueryOwnerEndpoint.ROUTE_HEADER);
        return ticket != null && queryPeers.forward(ticket, queryId, caller.principal(), caller.tenantClaim(),
                ownerEndpoint.get(), operation, observation, response);
    }

    private Response historicalStatus(String queryId, UserIdentity identity) {
        return queryManager.getHistoricalQueryState(queryId, identity.principal(),
                        identity.attributes().get("tenant_id"))
                .map(state -> Response.ok(QueryStatusResponse.historical(queryId, state.name())).build())
                .orElseGet(() -> queryNotFound(queryId));
    }

    private static Response ownerUnavailable() {
        return Response.status(Response.Status.NOT_FOUND)
                .entity(new ErrorDetail("QUERY_OWNER_UNAVAILABLE", null,
                        "Live query owner is unavailable on this coordinator"))
                .build();
    }

    private static Response queryNotFound(String queryId) {
        return Response.status(Response.Status.NOT_FOUND)
                .entity(new ErrorDetail("NOT_FOUND", null, "Query not found: " + queryId)).build();
    }

    private static Response statusResponse(String queryId, QueryStateMachine.Status status,
            QueryStateMachine owner, QueryAccess access) {
        if (!access.permits(owner)) return queryNotFound(queryId);
        ErrorDetail error = status.error() == null ? null : QueryResponseMapper.failure(status.error());
        var result = Response.ok(new QueryStatusResponse(queryId, status.state().name(),
                error, stats(status, owner), status.disposition(), status.endpoint(), status.version(),
                status.drained(), QueryResponseMapper.branchSelection(status.branchSelection()))).build();
        access.requireCurrent();
        return result;
    }

    /**
     * The counts this query's own terminal evidence proves. A count with no evidence behind it is reported as
     * absent: a client that sees zero rows written would read that as proof the write published nothing, and a
     * driver would return zero affected rows for a statement that in fact changed data.
     */
    private static QueryStats stats(QueryStateMachine.Status status, QueryStateMachine owner) {
        var write = status.committedWrite();
        var audit = owner.terminalAudit().orElse(null);
        Long wallTimeMs = audit == null ? null : audit.wallTimeMs();
        Long queuedTimeMs = owner.queuedTimeMs();
        if (wallTimeMs == null && queuedTimeMs == null && write == null) {
            return null;
        }
        // rows_returned stays absent: results stream to the client from a Worker, so this Coordinator has no
        // observation of the rows a client actually consumed, and a delivered count it invented would be read
        // as a delivery guarantee.
        return new QueryStats(wallTimeMs, queuedTimeMs, null,
                write == null ? null : write.rowsWritten(), write == null ? null : write.affectedRows());
    }

    /** Requests cancellation of a running query. */
    @POST
    @Path("/{queryId}/cancel")
    public void cancelQuery(@PathParam("queryId") String queryId,
            @Context ContainerRequestContext requestContext, @Suspended AsyncResponse response) {
        var caller = caller(requestContext);
        var owner = queryManager.getStateMachine(queryId);
        if (owner == null && relay(queryId, caller, QueryPeerOperation.CANCEL, null, requestContext, response)) {
            return;
        }
        response.resume(cancelLocal(queryId, caller, owner));
    }

    Response cancelLocal(String queryId, Caller caller) {
        return cancelLocal(queryId, caller, queryManager.getStateMachine(queryId));
    }

    private Response cancelLocal(String queryId, Caller caller, QueryStateMachine owner) {
        var access = caller.select(queryManager);
        if (!access.permits(owner)) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity(new CancelResponse(queryId, false, "NOT_FOUND"))
                    .build();
        }
        var state = owner.status().state();
        access.requireCurrent();
        if (isTerminalState(state)) {
            return Response.ok(new CancelResponse(queryId, false, "ALREADY_TERMINAL"))
                    .build();
        }
        boolean cancelled = queryManager.cancelResident(queryId, owner, access);
        if (cancelled) {
            return Response.status(HTTP_STATUS_ACCEPTED)
                    .entity(new CancelResponse(queryId, true, "CANCEL_ACCEPTED"))
                    .build();
        }
        return Response.ok(new CancelResponse(queryId, false, "ALREADY_TERMINAL"))
                .build();
    }

    /** Returns the flame-graph profile of a query as SVG. */
    @GET
    @Path("/profile/{queryId}")
    @Produces("image/svg+xml")
    public void getProfile(@PathParam("queryId") String queryId,
            @Context ContainerRequestContext requestContext, @Suspended AsyncResponse response) {
        var caller = caller(requestContext);
        var owner = queryManager.getStateMachine(queryId);
        if (owner == null
                && relay(queryId, caller, QueryPeerOperation.FLAME_GRAPH, null, requestContext, response)) {
            return;
        }
        response.resume(flameGraph(queryId, caller, owner));
    }

    Response flameGraphLocal(String queryId, Caller caller) {
        return flameGraph(queryId, caller, queryManager.getStateMachine(queryId));
    }

    private Response flameGraph(String queryId, Caller caller, QueryStateMachine owner) {
        if (profilerEndpoint == null) {
            return Response.status(Response.Status.NOT_FOUND)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(new ErrorDetail("NOT_FOUND", "NOT_FOUND", "Profiler not available"))
                    .build();
        }
        var access = caller.select(queryManager);
        if ((owner != null || access.tenant().isPresent()) && !access.permits(owner)) {
            return profileNotFound(queryId);
        }
        byte[] flameGraphData;
        try {
            flameGraphData = profilerEndpoint.getFlameGraph(queryId);
        } catch (org.pangrova.observability.api.exception.ProfilingUnavailableException unavailable) {
            return Response.status(Response.Status.NOT_IMPLEMENTED)
                    .type(MediaType.APPLICATION_JSON)
                    .entity(new ErrorDetail("UNSUPPORTED_CAPABILITY", "UNSUPPORTED_CAPABILITY",
                            unavailable.getMessage()))
                    .build();
        }
        if (flameGraphData == null || flameGraphData.length == 0 || owner == null) {
            return profileNotFound(queryId);
        }
        access.requireCurrent();
        return Response.ok(flameGraphData, "image/svg+xml").build();
    }

    /** Returns the structured JSON profile of a query. */
    @GET
    @Path("/profile/{queryId}/json")
    @Produces(MediaType.APPLICATION_JSON)
    public void getProfileJson(@PathParam("queryId") String queryId,
            @QueryParam("history") @DefaultValue("false") boolean history,
            @Context ContainerRequestContext requestContext, @Suspended AsyncResponse response) {
        var caller = caller(requestContext);
        var owner = queryManager.getStateMachine(queryId);
        if (!history && owner == null
                && relay(queryId, caller, QueryPeerOperation.PROFILE, null, requestContext, response)) {
            return;
        }
        response.resume(jsonProfile(queryId, caller, history, owner));
    }

    Response jsonProfileLocal(String queryId, Caller caller) {
        return jsonProfile(queryId, caller, false, queryManager.getStateMachine(queryId));
    }

    private Response jsonProfile(String queryId, Caller caller, boolean history, QueryStateMachine owner) {
        if (queryProfileService == null) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity(new ErrorDetail("NOT_FOUND", "NOT_FOUND",
                            "Query profile service not available"))
                    .build();
        }
        return queryProfileService.getVisibleProfile(queryId, caller.select(queryManager), owner, history)
                .map(profile -> Response.ok(profile).build()).orElseGet(() -> profileNotFound(queryId));
    }

    private static Response profileNotFound(String queryId) {
        return Response.status(Response.Status.NOT_FOUND).type(MediaType.APPLICATION_JSON)
                .entity(new ErrorDetail("NOT_FOUND", "NOT_FOUND", "No profile data for query: " + queryId))
                .build();
    }

    private static void validateSubmitRequest(SubmitQueryRequest request) {
        if (request == null || request.query() == null || request.query().isBlank()) {
            throw new IllegalArgumentException(
                    "query field is required and must not be blank");
        }
    }

    record CancelResponse(String query_id, boolean cancelled, String outcome) {}

    private static boolean isTerminalState(QueryState state) {
        return state == QueryState.FINISHED
                || state == QueryState.FAILED
                || state == QueryState.CANCELLED;
    }
}
