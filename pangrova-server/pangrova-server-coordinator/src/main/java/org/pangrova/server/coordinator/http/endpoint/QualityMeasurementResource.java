package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;

/** A single committed write check. Its original object can contain other principals' rules. */
@Path("/v1/query/{execution}/quality/{rule}")
@Produces(MediaType.APPLICATION_JSON)
public final class QualityMeasurementResource {
    public record Target(String execution, long rule, String catalog, String schema, String table, UUID tableId) {}

    public record Measurement(@JsonProperty("rule_id") long ruleId,
            @JsonProperty("committed_revision") long committedRevision,
            @JsonProperty("total_rows") long totalRows,
            @JsonProperty("failed_rows") long failedRows) {
        @JsonProperty("passed")
        public boolean passed() { return failedRows == 0; }
    }

    @FunctionalInterface
    public interface History {
        Optional<Measurement> read(UserIdentity user, String tenant, Target target);
    }

    private final BiFunction<String, String, QueryAccess> membership;
    private final History history;

    public QualityMeasurementResource(BiFunction<String, String, QueryAccess> membership, History history) {
        this.membership = Objects.requireNonNull(membership);
        this.history = Objects.requireNonNull(history);
    }

    /**
     * Return a single committed rule measurement to the authenticated writer and rule owner.
     * The current tenant membership must still hold after the authority read. Missing and
     * inaccessible records share one response, with no locator for the original batch.
     */
    @GET
    public Response read(@PathParam("execution") String execution, @PathParam("rule") long rule,
            @QueryParam("catalog") String catalog, @QueryParam("schema") String schema,
            @QueryParam("table") String table, @QueryParam("table_id") String tableId,
            @Context ContainerRequestContext request) {
        if (request == null || !(request.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY)
                instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()
                || user.principal().indexOf(0) >= 0) {
            throw new ForbiddenException("Authenticated query owner required");
        }
        String claim = user.attributes().get("tenant_id");
        var access = membership.apply(user.principal(), claim);
        var tenant = access.tenant().orElseThrow(ForbiddenException::new).tenantId();
        if (!user.principal().equals(access.principal()) || claim != null && !claim.equals(tenant)) {
            throw new ForbiddenException("Quality result tenant mismatch");
        }
        if (rule <= 0 || tableId == null || execution == null || execution.isBlank() || catalog == null
                || catalog.isBlank() || schema == null || schema.isBlank() || table == null || table.isBlank()) {
            throw new IllegalArgumentException("A rule and complete table identity are required");
        }
        var id = UUID.fromString(tableId);
        if (!id.toString().equals(tableId)) throw new IllegalArgumentException("Canonical table_id required");
        access.requireCurrent();
        Optional<Measurement> measurement;
        try {
            measurement = history.read(user, tenant, new Target(execution, rule, catalog, schema, table, id));
        } catch (AuthorizationDeniedException hidden) {
            // A missing schema grant must reveal no more than a hidden rule or table UUID.
            measurement = Optional.empty();
        }
        access.requireCurrent();
        var row = measurement.orElseThrow(NotFoundException::new);
        if (row.ruleId() != rule || row.committedRevision() <= rule
                || row.failedRows() < 0 || row.failedRows() > row.totalRows()) {
            throw new IllegalStateException("Quality result does not match the requested rule");
        }
        return Response.ok(row)
                .header("Cache-Control", "private, no-store").build();
    }
}
