package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.NotAuthorizedException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.streaming.api.watermark.CdcWatermarkManager;

import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.UUID;

/** Authenticated CDC consumer registration, renewal and watermark policy enrollment. */
@Path("/v1/streaming")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public final class StreamingResource {
    private static final int UUID_LENGTH = 36;
    private static final long DEFAULT_MAX_PENDING_BYTES = 64L * 1024 * 1024;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private final CdcLifecycleManager cdcManager;
    private final CdcWatermarkManager watermarks;

    public StreamingResource(CdcLifecycleManager cdcManager) {
        this(cdcManager, cdcManager instanceof CdcWatermarkManager manager ? manager : null);
    }

    public StreamingResource(CdcLifecycleManager cdcManager, CdcWatermarkManager watermarks) {
        this.cdcManager = Objects.requireNonNull(cdcManager);
        this.watermarks = watermarks;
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

    /** Enroll an explicit bounded-lateness watermark policy on the caller's current stream. */
    @POST
    @Path("/cdc/watermark")
    public Response enrollCdcWatermark(JsonNode node, @HeaderParam("Idempotency-Key") String key,
                                       @Context ContainerRequestContext context) {
        var caller = caller(context, key, node);
        if (watermarks == null) {
            throw new ServiceUnavailableException("CDC watermark enrollment is unavailable");
        }
        String stream = node.has("stream") ? text(node, "stream") : text(node, "stream_name");
        try {
            return Response.ok(watermarks.enroll(caller, stream, allowedLateness(node))).build();
        } catch (org.pangrova.common.exception.StaleEpochException stale) {
            var conflict = new WebApplicationException("Stale CDC stream revision",
                    Response.status(Response.Status.CONFLICT).build());
            conflict.addSuppressed(stale);
            throw conflict;
        }
    }

    private static Duration allowedLateness(JsonNode node) {
        if (node.has("allowed_lateness")) {
            try {
                var parsed = Duration.parse(text(node, "allowed_lateness"));
                if (parsed.isNegative()) throw new BadRequestException("Invalid allowed_lateness");
                return parsed;
            } catch (DateTimeParseException invalid) {
                throw new BadRequestException("Invalid allowed_lateness", invalid);
            }
        }
        if (!node.has("allowed_lateness_seconds") && !node.has("allowed_lateness_nanos")) {
            throw new BadRequestException("Invalid allowed_lateness_seconds");
        }
        long seconds = nonNegative(node, "allowed_lateness_seconds", 0);
        long nanos = nonNegative(node, "allowed_lateness_nanos", 0);
        if (nanos >= NANOS_PER_SECOND) throw new BadRequestException("Invalid allowed_lateness_nanos");
        try {
            return Duration.ofSeconds(seconds, nanos);
        } catch (ArithmeticException overflow) {
            throw new BadRequestException("Invalid allowed_lateness_seconds", overflow);
        }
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

    private static long nonNegative(JsonNode node, String name, long fallback) {
        if (!node.has(name)) return fallback;
        JsonNode value = node.get(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
            throw new BadRequestException("Invalid " + name);
        }
        return value.longValue();
    }
}
