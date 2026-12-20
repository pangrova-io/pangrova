package org.pangrova.server.coordinator.http.endpoint.file;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.json.JsonMapperFactory;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Public intent, progress and cancellation for exact version Stage-to-managed FILE imports. */
@Path("/v1/stage-imports")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class StageImportsResource {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final TypeReference<Map<String, Object>> REQUEST = new TypeReference<>() {};
    private final StageImportJobService service;
    private final TenantResolver tenants;

    /** Only governed imports or an explicitly enabled, fully qualified exact writer may serve clients. */
    public StageImportsResource(StageImportJobService service, TenantResolver tenants) {
        this.service = Objects.requireNonNull(service);
        if (!service.publicImportEnabled()) {
            throw new IllegalArgumentException("Private exact Stage cannot expose a public import resource");
        }
        this.tenants = Objects.requireNonNull(tenants);
    }

    StageImportJobService service() {
        return service;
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

    /** Logical source outcomes only; pages never mint grants or read provider payloads. */
    @GET
    @Path("/{importId}/sources")
    public Response describeSources(@PathParam("importId") String id,
            @QueryParam("offset") @DefaultValue("0") int offset,
            @QueryParam("limit") @DefaultValue("64") int limit,
            @Context ContainerRequestContext context) {
        var actor = actor(context);
        return response(Response.ok(service.describeSources(uuid(id), actor.tenantId(), actor.identity(),
                offset, limit)));
    }

    /** Records cancellation intent; an accepted response is not a physical-drain acknowledgement. */
    @DELETE
    @Path("/{importId}")
    public Response cancel(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        var actor = actor(context);
        return response(Response.accepted(service.cancel(uuid(id), actor.tenantId(), actor.identity())));
    }

    static StageImportRequest parse(JsonNode body) {
        if (body == null || !body.isObject()) {
            throw new IllegalArgumentException("Stage import requires one typed source selection");
        }
        return StageImportRequest.fromWire(JSON.convertValue(body, REQUEST));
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
