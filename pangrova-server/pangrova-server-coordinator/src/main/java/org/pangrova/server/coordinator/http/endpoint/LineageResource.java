package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.container.ContainerRequestContext;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.tenant.TenantResolver;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * JAX-RS resource exposing query lineage lookups.
 *
 * <p>Reads terminal facts by query identity or by input and output dataset.</p>
 *
 * <p>Lineage is visible only to the principal that submitted the query in the caller's
 * active tenant. Ownership is read from the durable query audit record, so access does not
 * depend on the live query still being resident. When tenant authorization wiring is not
 * installed the resource denies every read instead of exposing deployment-wide lineage.</p>
 *
 * <p>Rejections are raised as JAX-RS or {@link IllegalArgumentException} failures so the shared
 * {@link CoordinatorExceptionMapper} renders the one flat {@code ErrorDetail} body every other
 * Coordinator route uses; a resource-built error body would not be classifiable by the client.</p>
 */
@Path("/v1/lineage")
@Produces(MediaType.APPLICATION_JSON)
public final class LineageResource {

    private static final String DENIAL = "Lineage requires an active tenant-bound identity";

    /** A dataset traversal under the same admission and visibility scope as a query lookup. */
    @FunctionalInterface
    public interface DatasetHistory {
        List<OwnedFact> find(Scope caller, QueryAccess access, String dataset, int limit, boolean source);
    }

    private final DatasetHistory datasets;
    private final Function<UserIdentity, QueryAccess> membership;
    private final BiFunction<String, QueryAccess, Optional<OwnedFact>> history;
    private final String namespace;

    /** Binds the durable lineage reads to the audit-ownership and tenant authorities. */
    public LineageResource(LineageQueryRepository repository,
            Supplier<TenantResolver> tenants, String namespace) {
        this((caller, access, dataset, limit, source) -> source
                ? repository.findBySourceDataset(caller, dataset, limit)
                : repository.findByTargetDataset(caller, dataset, limit), user -> {
                Scope original = resolve(tenants, namespace, user);
                return QueryAccess.scoped(original.principal(), original.tenantId(), () -> {
                    if (!original.equals(resolve(tenants, namespace, user))) throw new ForbiddenException(DENIAL);
                });
            }, (id, access) -> repository.findByQueryId(scope(namespace, access), id), namespace);
    }

    /** Select one authenticated terminal journal for query and dataset lookups. */
    public static LineageResource terminalHistory(BiFunction<String, String, QueryAccess> membership,
            BiFunction<String, QueryAccess, Optional<OwnedFact>> history, DatasetHistory datasets, String namespace) {
        return new LineageResource(datasets, user ->
                membership.apply(user.principal(), user.attributes().get("tenant_id")), history, namespace);
    }

    private LineageResource(DatasetHistory datasets, Function<UserIdentity, QueryAccess> membership,
            BiFunction<String, QueryAccess, Optional<OwnedFact>> history, String namespace) {
        this.datasets = Objects.requireNonNull(datasets);
        this.membership = Objects.requireNonNull(membership);
        this.history = Objects.requireNonNull(history);
        this.namespace = Objects.requireNonNull(namespace);
    }

    /** Looks up the lineage fact for a query. */
    @GET
    @Path("/query")
    public Response findByQueryId(@QueryParam("query_id") String queryId,
            @Context ContainerRequestContext request) {
        if (queryId == null || queryId.isBlank()) {
            throw new IllegalArgumentException("query_id is required");
        }
        var access = requireAccess(request);
        var caller = scope(namespace, access);
        var response = history.apply(queryId, access)
                .filter(selected -> visible(selected, caller))
                .map(OwnedFact::fact)
                .filter(fact -> queryId.equals(fact.queryId()))
                .map(LineageResponse::from);
        access.requireCurrent();
        return privateResponse(response.orElseThrow(
                () -> new NotFoundException("No lineage found for query " + queryId)));
    }

    /** Lists lineage facts that read from a dataset. */
    @GET
    @Path("/source")
    public Response findBySourceDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit,
            @Context ContainerRequestContext request) {
        return findByDataset(dataset, limit, request, true);
    }

    /** Lists lineage facts that write to a dataset. */
    @GET
    @Path("/target")
    public Response findByTargetDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit,
            @Context ContainerRequestContext request) {
        return findByDataset(dataset, limit, request, false);
    }

    private Response findByDataset(String dataset, int limit, ContainerRequestContext request, boolean source) {
        if (dataset == null || dataset.isBlank()) {
            throw new IllegalArgumentException("dataset is required");
        }
        var access = requireAccess(request);
        var caller = scope(namespace, access);
        if (limit < 1 || limit > 100) {
            throw new IllegalArgumentException("Lineage query limit must be within (0, 100]");
        }
        var selected = datasets.find(caller, access, dataset, limit, source);
        var facts = selected.stream()
                .filter(row -> visible(row, caller))
                .map(OwnedFact::fact)
                .filter(fact -> (source ? fact.lineage().inputs() : fact.lineage().outputs()).stream()
                        .anyMatch(member -> dataset.equals(member.name())))
                .limit(limit)
                .toList();
        var response = LineageListResponse.from(facts);
        access.requireCurrent();
        return privateResponse(response);
    }

    private static Response privateResponse(Object result) {
        return Response.ok(result).header("Cache-Control", "private, no-store").build();
    }

    private static boolean visible(OwnedFact selected, Scope caller) {
        return caller.equals(selected.owner()) && selected.fact().phase() != LineageEventType.START;
    }

    private static Scope scope(String namespace, QueryAccess access) {
        return new Scope(namespace, access.tenant().orElseThrow(() -> new ForbiddenException(DENIAL)).tenantId(),
                access.principal());
    }

    private QueryAccess requireAccess(ContainerRequestContext request) {
        if (request == null || !(request.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY)
                instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()
                || user.principal().indexOf(0) >= 0) {
            throw new ForbiddenException(DENIAL);
        }
        var access = membership.apply(user);
        var caller = scope(namespace, access);
        String claim = user.attributes().get("tenant_id");
        if (!caller.principal().equals(user.principal()) || claim != null && !claim.equals(caller.tenantId())) {
            throw new ForbiddenException(DENIAL);
        }
        return access;
    }

    private static Scope resolve(Supplier<TenantResolver> tenants, String namespace, UserIdentity user) {
        TenantResolver resolver = tenants.get();
        if (resolver == null) throw new ForbiddenException(DENIAL);
        return resolver.resolve(user).filter(tenant -> tenant.isActive())
                .map(tenant -> new Scope(namespace, tenant.tenantId(), user.principal()))
                .orElseThrow(() -> new ForbiddenException(DENIAL));
    }

    public record LineageResponse(String queryId, String phase, long timestampMs, String sql,
            List<DatasetRef> inputs, List<DatasetRef> outputs) {
        public LineageResponse {
            inputs = List.copyOf(inputs);
            outputs = List.copyOf(outputs);
        }

        static LineageResponse from(QueryLineageFact fact) {
            var lineage = fact.lineage();
            // Retain the response shape without exposing SQL text from the private journal.
            return new LineageResponse(fact.queryId(), fact.phase().name(), fact.timestampMs(), null,
                    lineage.inputs().stream().map(DatasetRef::from).toList(),
                    lineage.outputs().stream().map(DatasetRef::from).toList());
        }
    }

    public record LineageListResponse(List<LineageResponse> results) {
        public LineageListResponse {
            results = List.copyOf(results);
        }

        static LineageListResponse from(List<QueryLineageFact> facts) {
            return new LineageListResponse(facts.stream().map(LineageResponse::from).toList());
        }
    }

    public record DatasetRef(String namespace, String name, List<ColumnRef> columns) {
        public DatasetRef {
            columns = List.copyOf(columns);
        }

        static DatasetRef from(org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset dataset) {
            return new DatasetRef(dataset.namespace(), dataset.name(),
                    dataset.columns().stream()
                            .map(c -> new ColumnRef(c.name(), c.derivation().name()))
                            .toList());
        }
    }

    public record ColumnRef(String name, String derivation) {}
}
