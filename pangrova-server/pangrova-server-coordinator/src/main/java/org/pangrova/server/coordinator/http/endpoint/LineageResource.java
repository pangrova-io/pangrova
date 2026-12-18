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
import jakarta.ws.rs.core.SecurityContext;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.query.api.audit.QueryAuditStore;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.tenant.TenantResolver;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * JAX-RS resource exposing query lineage lookups.
 *
 * <p>Provides three read-only endpoints over the durable lineage outbox:
 * lookup by query identity, by source dataset, and by target dataset.</p>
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

    private final LineageQueryRepository repository;
    private final QueryAuditStore ownership;
    private final Supplier<TenantResolver> tenants;
    private final String namespace;

    /** Binds the durable lineage reads to the audit-ownership and tenant authorities. */
    public LineageResource(LineageQueryRepository repository, QueryAuditStore ownership,
            Supplier<TenantResolver> tenants, String namespace) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.ownership = Objects.requireNonNull(ownership, "ownership");
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        this.tenants = Objects.requireNonNull(tenants, "tenants");
    }

    /** Looks up the lineage fact for a query. */
    @GET
    @Path("/query")
    public Response findByQueryId(@QueryParam("query_id") String queryId,
            @Context SecurityContext security) {
        if (queryId == null || queryId.isBlank()) {
            throw new IllegalArgumentException("query_id is required");
        }
        var caller = requireCaller(security);
        var fact = repository.findByQueryId(namespace, queryId)
                .filter(candidate -> ownedBy(candidate.queryId(), caller));
        if (fact.isEmpty()) {
            throw new NotFoundException("No lineage found for query " + queryId);
        }
        return Response.ok(LineageResponse.from(fact.orElseThrow())).build();
    }

    /** Lists lineage facts that read from a dataset. */
    @GET
    @Path("/source")
    public Response findBySourceDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit,
            @Context SecurityContext security) {
        if (dataset == null || dataset.isBlank()) {
            throw new IllegalArgumentException("dataset is required");
        }
        var caller = requireCaller(security);
        var facts = visibleFacts(repository.findBySourceDataset(
                namespace, dataset, caller.tenantId(), caller.principal(), limit), caller);
        return Response.ok(LineageListResponse.from(facts)).build();
    }

    /** Lists lineage facts that write to a dataset. */
    @GET
    @Path("/target")
    public Response findByTargetDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit,
            @Context SecurityContext security) {
        if (dataset == null || dataset.isBlank()) {
            throw new IllegalArgumentException("dataset is required");
        }
        var caller = requireCaller(security);
        var facts = visibleFacts(repository.findByTargetDataset(
                namespace, dataset, caller.tenantId(), caller.principal(), limit), caller);
        return Response.ok(LineageListResponse.from(facts)).build();
    }

    private List<QueryLineageFact> visibleFacts(List<QueryLineageFact> facts, Caller caller) {
        return facts.stream().filter(fact -> ownedBy(fact.queryId(), caller)).toList();
    }

    private boolean ownedBy(String queryId, Caller caller) {
        return ownership.findById(queryId, caller.principal())
                .filter(record -> caller.tenantId().equals(record.tenantId()))
                .isPresent();
    }

    /** Resolves the authenticated principal and its active tenant; unmapped callers are denied. */
    private Caller requireCaller(SecurityContext security) {
        if (security == null || security.getUserPrincipal() == null) {
            throw new ForbiddenException(DENIAL);
        }
        String principal = security.getUserPrincipal().getName();
        TenantResolver resolver = tenants.get();
        if (principal == null || principal.isBlank() || resolver == null) {
            throw new ForbiddenException(DENIAL);
        }
        return resolver.resolve(new UserIdentity(principal, Set.of(), Map.of(), Instant.now()))
                .filter(tenant -> tenant.isActive())
                .map(tenant -> new Caller(principal, tenant.tenantId()))
                .orElseThrow(() -> new ForbiddenException(DENIAL));
    }

    private record Caller(String principal, String tenantId) {}

    public record LineageResponse(String queryId, String phase, long timestampMs, String sql,
            List<DatasetRef> inputs, List<DatasetRef> outputs) {
        public LineageResponse {
            inputs = List.copyOf(inputs);
            outputs = List.copyOf(outputs);
        }

        static LineageResponse from(QueryLineageFact fact) {
            var lineage = fact.lineage();
            return new LineageResponse(fact.queryId(), fact.phase().name(), fact.timestampMs(), fact.sql(),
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
