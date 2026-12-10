package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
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
import java.util.Optional;
import java.util.Set;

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
 */
@Path("/v1/lineage")
@Produces(MediaType.APPLICATION_JSON)
public final class LineageResource {

    private static final com.fasterxml.jackson.databind.ObjectMapper ERROR_JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();

    private final LineageQueryRepository repository;
    private final QueryAuditStore ownership;
    private final TenantResolver tenants;
    private final String namespace;

    /** Binds the durable lineage reads to the audit-ownership and tenant authorities. */
    public LineageResource(LineageQueryRepository repository, QueryAuditStore ownership,
            TenantResolver tenants, String namespace) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.ownership = Objects.requireNonNull(ownership, "ownership");
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        this.tenants = tenants;
    }

    /** Serializes the caller-supplied identifier so it cannot break out of the error body. */
    private static Response jsonError(Response.Status status, String message) {
        String body;
        try {
            body = ERROR_JSON.writeValueAsString(Map.of("error", message));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Lineage error body is not serializable", failure);
        }
        return Response.status(status).type(MediaType.APPLICATION_JSON).entity(body).build();
    }

    /** Looks up the lineage fact for a query. */
    @GET
    @Path("/query")
    public Response findByQueryId(@QueryParam("query_id") String queryId,
            @Context SecurityContext security) {
        if (queryId == null || queryId.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"query_id is required\"}")
                    .build();
        }
        var caller = caller(security);
        if (caller.isEmpty()) return denied();
        var fact = repository.findByQueryId(namespace, queryId)
                .filter(candidate -> ownedBy(candidate.queryId(), caller.orElseThrow()));
        if (fact.isEmpty()) {
            return jsonError(Response.Status.NOT_FOUND, "No lineage found for query " + queryId);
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
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"dataset is required\"}")
                    .build();
        }
        var caller = caller(security);
        if (caller.isEmpty()) return denied();
        var facts = visibleFacts(repository.findBySourceDataset(namespace, dataset, limit), caller.orElseThrow());
        return Response.ok(LineageListResponse.from(facts)).build();
    }

    /** Lists lineage facts that write to a dataset. */
    @GET
    @Path("/target")
    public Response findByTargetDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit,
            @Context SecurityContext security) {
        if (dataset == null || dataset.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"dataset is required\"}")
                    .build();
        }
        var caller = caller(security);
        if (caller.isEmpty()) return denied();
        var facts = visibleFacts(repository.findByTargetDataset(namespace, dataset, limit), caller.orElseThrow());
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

    /** Resolves the authenticated principal and its active tenant; empty means fail closed. */
    private Optional<Caller> caller(SecurityContext security) {
        if (security == null || security.getUserPrincipal() == null) {
            return Optional.empty();
        }
        String principal = security.getUserPrincipal().getName();
        if (principal == null || principal.isBlank() || tenants == null) {
            return Optional.empty();
        }
        return tenants.resolve(new UserIdentity(principal, Set.of(), Map.of(), Instant.now()))
                .map(tenant -> new Caller(principal, tenant.tenantId()));
    }

    private static Response denied() {
        return Response.status(Response.Status.FORBIDDEN)
                .entity("{\"error\":\"Lineage requires an active tenant-bound identity\"}")
                .build();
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
