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
import org.pangrova.common.client.stage.StageImportRetirement;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/** Public intent, progress and cancellation for exact version Stage-to-managed FILE imports. */
@Path("/v1/stage-imports")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class StageImportsResource {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final TypeReference<Map<String, Object>> REQUEST = new TypeReference<>() {};
    private final StageImportJobService service;
    private final Function<UserIdentity, String> activeTenant;
    private final Optional<FileSpaceAuthority> metaAuthority;
    private final Retirement retirement;

    /** Bound only by the installation with a separate signed FILE retirement role. */
    @FunctionalInterface
    public interface Retirement {
        StageImportRetirement retire(UUID importId, String manifestSha256, String sourceSha256, String tenant,
                UserIdentity actor) throws java.io.IOException;
    }

    /** Only governed imports or an explicitly enabled, fully qualified exact writer may serve clients. */
    public StageImportsResource(StageImportJobService service, TenantResolver tenants) {
        this(service, tenants, Optional.empty());
    }

    /** The transactional deployment retains its original membership and publication locks. */
    public StageImportsResource(StageImportJobService service, TenantResolver tenants,
            Optional<Retirement> retirement) {
        this(service, user -> tenants.resolve(user).filter(ResolvedTenantContext::isActive)
                .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"))
                .tenantId(), Optional.empty(), retirement);
        Objects.requireNonNull(tenants);
    }

    /** Pin membership and FILE checks to the same authority through the control response. */
    public StageImportsResource(StageImportJobService service, Function<UserIdentity, String> activeTenant,
            Optional<FileSpaceAuthority> metaAuthority, Optional<Retirement> retirement) {
        this.retirement = retirement.orElse((id, manifest, source, tenant, actor) -> {
            throw new AuthorizationDeniedException("Stage retirement is unavailable");
        });
        this.service = Objects.requireNonNull(service);
        if (!service.publicImportEnabled()) {
            throw new IllegalArgumentException("Private exact Stage cannot expose a public import resource");
        }
        this.activeTenant = Objects.requireNonNull(activeTenant);
        this.metaAuthority = Objects.requireNonNull(metaAuthority);
    }

    StageImportJobService service() {
        return service;
    }

    Optional<FileSpaceAuthority> metaAuthority() {
        return metaAuthority;
    }

    /** Creates an idempotent logical import intent; actual object reads happen on admitted Workers. */
    @POST
    public Response submit(JsonNode body, @Context ContainerRequestContext context) {
        return authorized(authenticated(context), actor ->
                response(Response.accepted(service.submit(actor.tenantId(), actor.identity(), parse(body)))));
    }

    /** Stores one bounded page without creating a runnable import or releasing any source ticket. */
    @jakarta.ws.rs.PUT
    @Path("/{importId}/intake/{ordinal}")
    public Response intake(@PathParam("importId") String id, @PathParam("ordinal") int ordinal,
            java.io.InputStream payload, @Context ContainerRequestContext context) throws java.io.IOException {
        var user = authenticated(context);
        int maxBody = 512 * 1024;
        byte[] data = payload.readNBytes(maxBody + 1);
        if (data.length == 0 || data.length > maxBody) {
            throw new IllegalArgumentException("Invalid Stage intake payload");
        }
        JsonNode body;
        try {
            body = JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readTree(data);
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalArgumentException("Malformed Stage intake JSON", malformed);
        }
        if (body == null || !body.isObject() || body.size() != 5 || !body.path("sourceCount").isIntegralNumber()
                || !body.path("sourceCount").canConvertToInt()) {
            throw new IllegalArgumentException("Invalid Stage intake header");
        }
        var selection = org.pangrova.common.file.StageSourceSelection.fromWire(JSON.convertValue(body.path("selection"),
                new com.fasterxml.jackson.core.type.TypeReference<java.util.Map<String, Object>>() {}));
        var request = new StageImportRequest(uuid(id), uuid(requiredText(body, "stageId")),
                uuid(requiredText(body, "destinationTableId")), selection);
        var page = new org.pangrova.persistence.file.api.importing.StageImportJobStore.IntakePage(
                ordinal, body.path("sourceCount").intValue(), requiredText(body, "selectionSha256"), selection);
        return authorized(user, actor ->
                response(Response.accepted(service.intake(actor.tenantId(), actor.identity(), request, page))));
    }

    /** Verifies all immutable page commitments, then activates the existing canonical import. */
    @POST
    @Path("/{importId}/seal-intake")
    public Response sealIntake(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        return authorized(authenticated(context), actor ->
                response(Response.accepted(service.sealIntake(uuid(id), actor.tenantId(), actor.identity()))));
    }

    private static String requiredText(JsonNode body, String name) {
        var value = body.path(name).textValue();
        if (value == null) throw new IllegalArgumentException("Stage intake requires " + name);
        return value;
    }

    /** Reports only exact logical progress, without source object URIs or bearer grants. */
    @GET
    @Path("/{importId}")
    public Response describe(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        return authorized(authenticated(context), actor ->
                response(Response.ok(service.describe(uuid(id), actor.tenantId(), actor.identity()))));
    }

    /** Logical source outcomes only; pages never mint grants or read provider payloads. */
    @GET
    @Path("/{importId}/sources")
    public Response describeSources(@PathParam("importId") String id,
            @QueryParam("offset") @DefaultValue("0") int offset,
            @QueryParam("limit") @DefaultValue("64") int limit,
            @Context ContainerRequestContext context) {
        return authorized(authenticated(context), actor -> response(Response.ok(
                service.describeSources(uuid(id), actor.tenantId(), actor.identity(), offset, limit))));
    }

    /** Request one displaced candidate by its original logical receipt. A selected FILE is never eligible. */
    @POST
    @Path("/{importId}/retire-displaced")
    public Response retireDisplaced(@PathParam("importId") String id, JsonNode body,
            @Context ContainerRequestContext context) {
        // Retirement has its own storage lease and rechecks current permissions
        // before the provider operation. Do not carry an ACL across object I/O.
        var actor = actor(authenticated(context));
        if (body == null || !body.isObject() || body.size() != 2) {
            throw new IllegalArgumentException("Expected original Stage manifest and source digests");
        }
        String manifest = body.path("manifestSha256").textValue();
        String source = body.path("sourceSha256").textValue();
        Sha256Digests.requireSha256(manifest, "Stage manifest");
        Sha256Digests.requireSha256(source, "Stage source");
        try {
            return response(Response.ok(retirement.retire(uuid(id), manifest, source, actor.tenantId(),
                    actor.identity())));
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Exact Stage retirement outcome is unconfirmed", failure);
        }
    }

    /** Records cancellation intent; an accepted response is not a physical-drain acknowledgement. */
    @DELETE
    @Path("/{importId}")
    public Response cancel(@PathParam("importId") String id, @Context ContainerRequestContext context) {
        // Cancellation persists intent and may wait for an in-flight Worker.
        var actor = actor(authenticated(context));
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

    private static UserIdentity authenticated(ContainerRequestContext context) {
        Object property = context == null ? null : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new AuthenticationRequiredException("Stage import requires an authenticated principal");
        }
        return user;
    }

    private Actor actor(UserIdentity user) {
        return new Actor(activeTenant.apply(user), user);
    }

    private Response authorized(UserIdentity user, Function<Actor, Response> request) {
        if (metaAuthority.isEmpty()) return request.apply(actor(user));
        return metaAuthority.orElseThrow().read(() -> request.apply(actor(user)));
    }

    private static Response response(Response.ResponseBuilder builder) {
        return builder.header("Cache-Control", "no-store").header("Referrer-Policy", "no-referrer").build();
    }
}
