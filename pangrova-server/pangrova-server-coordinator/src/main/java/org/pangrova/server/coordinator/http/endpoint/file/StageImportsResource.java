package org.pangrova.server.coordinator.http.endpoint.file;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Public intent, progress and cancellation for exact version Stage-to-managed FILE imports. */
@Path("/v1/stage-imports")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class StageImportsResource {
    private static final Set<String> REQUEST_FIELDS = Set.of("importId", "stageId", "destinationTableId", "paths");
    private final StageImportJobService service;
    private final TenantResolver tenants;

    public StageImportsResource(StageImportJobService service, TenantResolver tenants) {
        this.service = Objects.requireNonNull(service);
        this.tenants = Objects.requireNonNull(tenants);
    }

    /** Creates an idempotent logical import intent; actual object reads happen on admitted Workers. */
    @POST
    public Response submit(JsonNode body, @Context ContainerRequestContext context) {
        var actor = actor(context);
        return response(Response.accepted(service.submit(actor.tenantId(), actor.identity(), parse(body))));
    }

    /** Reports only exact logical progress, without source object URIs or bearer grants. */
    @GET
    @Path("/{importId}")
    public Response describe(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        var actor = actor(context);
        return response(Response.ok(service.describe(uuid(id), actor.tenantId(), actor.identity())));
    }

    /** Records cancellation intent; an accepted response is not a physical-drain acknowledgement. */
    @DELETE
    @Path("/{importId}")
    public Response cancel(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        var actor = actor(context);
        return response(Response.accepted(service.cancel(uuid(id), actor.tenantId(), actor.identity())));
    }

    static StageImportJobService.Request parse(JsonNode body) {
        if (body == null || !body.isObject()) throw new IllegalArgumentException("Stage import request required");
        var actual = new HashSet<String>();
        body.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(REQUEST_FIELDS) || !body.get("paths").isArray()
                || body.get("paths").isEmpty() || body.get("paths").size() > StageImportManifest.MAX_SOURCES) {
            throw new IllegalArgumentException("Stage import needs exact bounded request fields");
        }
        var paths = new ArrayList<String>();
        body.get("paths").forEach(path -> {
            if (!path.isTextual()) throw new IllegalArgumentException("Stage path must be text");
            paths.add(path.textValue());
        });
        return new StageImportJobService.Request(uuid(text(body, "importId")), uuid(text(body, "stageId")),
                uuid(text(body, "destinationTableId")).toString(), paths);
    }

    private static String text(JsonNode body, String name) {
        var value = body.get(name);
        if (!value.isTextual()) throw new IllegalArgumentException("Stage identity must be text");
        return value.textValue();
    }

    private static UUID uuid(String value) {
        UUID id = UUID.fromString(value);
        if (!id.toString().equals(value)) throw new IllegalArgumentException("Invalid Stage identity");
        return id;
    }

    private record Actor(String tenantId, UserIdentity identity) {}

    private Actor actor(ContainerRequestContext context) {
        Object property = context == null ? null : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new AuthenticationRequiredException("Stage import requires an authenticated principal");
        }
        var tenant = tenants.resolve(user).filter(ResolvedTenantContext::isActive)
                .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
        return new Actor(tenant.tenantId(), user);
    }

    private static Response response(Response.ResponseBuilder builder) {
        return builder.header("Cache-Control", "no-store").header("Referrer-Policy", "no-referrer").build();
    }
}
