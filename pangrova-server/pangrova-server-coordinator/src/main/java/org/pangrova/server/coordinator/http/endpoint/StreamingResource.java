package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.NotAuthorizedException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;

import java.util.Objects;
import java.util.UUID;

/** Authenticated CDC consumer registration and renewal. */
@Path("/v1/streaming")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public final class StreamingResource {
    private static final int UUID_LENGTH = 36;
    private static final long DEFAULT_MAX_PENDING_BYTES = 64L * 1024 * 1024;
    private final CdcLifecycleManager cdcManager;

    public StreamingResource(CdcLifecycleManager cdcManager) {
        this.cdcManager = Objects.requireNonNull(cdcManager);
    }

    /** Register a consumer under the authenticated active tenant. */
    @POST
    @Path("/cdc/register")
    public Response registerCdc(JsonNode node, @HeaderParam("Idempotency-Key") String key,
                                @Context ContainerRequestContext context) {
        var caller = caller(context, key, node);
        String consumer = text(node, "consumer_id");
        long writes = positive(node, "max_concurrent_writes", 4);
        long bytes = positive(node, "max_pending_bytes", DEFAULT_MAX_PENDING_BYTES);
        if (writes > Integer.MAX_VALUE) throw new BadRequestException("Invalid max_concurrent_writes");
        return Response.ok(cdcManager.register(caller, consumer, (int) writes, bytes)).build();
    }

    @POST
    @Path("/cdc/heartbeat")
    public Response cdcHeartbeat(JsonNode node, @HeaderParam("Idempotency-Key") String key,
                                 @Context ContainerRequestContext context) {
        var caller = caller(context, key, node);
        cdcManager.heartbeat(caller, uuid(text(node, "stream_id")));
        return Response.noContent().build();
    }

    private static CdcLifecycleManager.Caller caller(ContainerRequestContext context, String key, JsonNode node) {
        if (!(context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY) instanceof UserIdentity user)) {
            throw new NotAuthorizedException("Bearer");
        }
        if (node == null || !node.isObject()) throw new BadRequestException("Expected a CDC request");
        return new CdcLifecycleManager.Caller(user.principal(), user.attributes().get("tenant_id"),
                node.has("tenant_id") ? text(node, "tenant_id") : null, uuid(key));
    }

    private static UUID uuid(String value) {
        if (value != null && value.length() == UUID_LENGTH) {
            try {
                UUID parsed = UUID.fromString(value);
                if (parsed.toString().equals(value) && !parsed.equals(new UUID(0, 0))) return parsed;
            } catch (IllegalArgumentException invalid) {
                throw new BadRequestException("Invalid CDC UUID", invalid);
            }
        }
        throw new BadRequestException("Expected a nonzero canonical UUID");
    }

    private static String text(JsonNode node, String name) {
        String value = node.path(name).textValue();
        if (value == null || value.isBlank() || value.chars().anyMatch(Character::isISOControl)
                || value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 1024) {
            throw new BadRequestException("Invalid " + name);
        }
        return value;
    }

    private static long positive(JsonNode node, String name, long fallback) {
        if (!node.has(name)) return fallback;
        JsonNode value = node.get(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() <= 0) {
            throw new BadRequestException("Invalid " + name);
        }
        return value.longValue();
    }
}
