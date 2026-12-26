package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Explicit authenticated SQL session lifecycle.
 * The production assembly shares the same durable authority with query admission and SET.
 */
@Path("/v1/sql-sessions")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class SqlSessionResource {
    private static final Set<String> OPEN_FIELDS = Set.of("properties", "lifetime_ms");
    private static final int MAX_OPEN_BYTES = 16 * 1024;
    private static final int MAX_PROPERTIES = 4;
    private static final ObjectReader OPEN_READER = JsonMapperFactory.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final SqlSessionStore store;
    private final TenantResolver tenants;
    private final AuthenticationManager authentication;

    public SqlSessionResource(SqlSessionStore store, TenantResolver tenants, AuthenticationManager authentication) {
        this.store = Objects.requireNonNull(store, "SQL session store");
        this.tenants = Objects.requireNonNull(tenants, "tenant resolver");
        this.authentication = Objects.requireNonNull(authentication, "original authentication issuer");
    }

    /** Uses a client key and returns the immutable revision-zero receipt, not the latest head. */
    @POST
    public Response open(InputStream body, @HeaderParam("Idempotency-Key") List<String> keys,
            @Context ContainerRequestContext context) {
        var owner = owner(context);
        var request = parseOpen(body, keys);
        requireForeground(context, SqlSessionForegroundRequests.open(owner, request));
        return noStore(Response.ok(receipt(store.openOrReplay(owner, request))));
    }

    /** An active head is only a discovery receipt; submission must still admit its exact revision. */
    @GET
    @Path("/{sessionId}")
    public Response activeHead(@PathParam("sessionId") String sessionId, @Context ContainerRequestContext context) {
        var owner = owner(context);
        UUID session = canonicalUuid(sessionId);
        requireForeground(context, SqlSessionForegroundRequests.activeHead(owner, session));
        return noStore(Response.ok(receipt(store.activeHead(owner, session))));
    }

    /** Replays a specific accepted SET operation, even after a later revision or closure. */
    @GET
    @Path("/{sessionId}/receipts/{queryId}")
    public Response assignmentReceipt(@PathParam("sessionId") String sessionId, @PathParam("queryId") String queryId,
            @Context ContainerRequestContext context) {
        var owner = owner(context);
        var key = new SqlSessionState.ReceiptKey(canonicalUuid(sessionId), canonicalUuid(queryId).toString());
        requireForeground(context, SqlSessionForegroundRequests.assignmentReceipt(owner, key));
        var accepted = store.mutationReceipt(owner, key)
                .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        return noStore(Response.ok(receipt(accepted)));
    }

    /** Monotonic closure is idempotent and never cancels already admitted queries. */
    @DELETE
    @Path("/{sessionId}")
    public Response close(@PathParam("sessionId") String sessionId, @Context ContainerRequestContext context) {
        var owner = owner(context);
        UUID session = canonicalUuid(sessionId);
        requireForeground(context, SqlSessionForegroundRequests.close(owner, session));
        store.close(owner, session);
        return noStore(Response.noContent());
    }

    private void requireForeground(ContainerRequestContext context,
            ForegroundAuthenticationProof.ForegroundSqlSessionRequest exact) {
        Object issued = context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY);
        if (!(issued instanceof ForegroundAuthenticationProof proof)) {
            throw new AuthenticationRequiredException("SQL session requires the original foreground authentication");
        }
        try {
            proof.bindSessionRequest(exact);
            var actual = authentication.requireIssuedForegroundSessionProof(proof, exact);
            if (!actual.equals(context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY))) {
                throw new SecurityException("Different original authenticated identity");
            }
        } catch (SecurityException invalid) {
            throw new AuthenticationRequiredException("Original foreground SQL session authentication is unavailable");
        }
    }

    private SqlSessionState.Owner owner(ContainerRequestContext context) {
        Object property = context == null ? null : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new AuthenticationRequiredException("SQL session requires an authenticated principal");
        }
        var tenant = tenants.resolve(user).filter(ResolvedTenantContext::isActive)
                .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
        return new SqlSessionState.Owner(tenant.tenantId(), user.principal());
    }

    private static SqlSessionState.Open parseOpen(InputStream input, List<String> keys) {
        String digest = openKey(keys);
        JsonNode body = openBody(input);
        var actual = new HashSet<String>();
        body.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(OPEN_FIELDS)) throw invalidOpen();
        JsonNode lifetime = body.path("lifetime_ms");
        JsonNode properties = body.path("properties");
        if (!lifetime.isIntegralNumber() || !lifetime.canConvertToLong()
                || !properties.isObject() || properties.size() > MAX_PROPERTIES) {
            throw invalidOpen();
        }
        var defaults = new HashMap<String, String>();
        properties.fields().forEachRemaining(entry -> {
            if (!entry.getValue().isTextual()) throw invalidOpen();
            defaults.put(entry.getKey(), entry.getValue().textValue());
        });
        try {
            return new SqlSessionState.Open(digest, defaults, lifetime.longValue());
        } catch (IllegalArgumentException | java.time.DateTimeException | java.util.IllformedLocaleException invalid) {
            throw invalidOpen();
        }
    }

    private static JsonNode openBody(InputStream input) {
        if (input == null) throw invalidOpen();
        try {
            byte[] bytes = input.readNBytes(MAX_OPEN_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_OPEN_BYTES) throw invalidOpen();
            JsonNode body = OPEN_READER.readTree(bytes);
            if (body == null || !body.isObject()) throw invalidOpen();
            return body;
        } catch (IOException invalid) {
            // The error must not echo raw request contents or the open key.
            throw invalidOpen();
        }
    }

    private static String openKey(List<String> keys) {
        if (keys == null || keys.size() != 1) throw invalidKey();
        return Sha256Digests.sha256Hex(SqlSessionIdempotencyKeys.requireValid(keys.get(0)));
    }

    private static UUID canonicalUuid(String text) {
        if (text == null) throw invalidUuid();
        UUID value;
        try {
            value = UUID.fromString(text);
        } catch (IllegalArgumentException invalid) {
            throw invalidUuid();
        }
        if (!value.toString().equals(text)) throw invalidUuid();
        return value;
    }

    private static IllegalArgumentException invalidUuid() {
        return new IllegalArgumentException("SQL session requires a canonical UUID");
    }

    private static IllegalArgumentException invalidOpen() {
        return new IllegalArgumentException("Invalid SQL session open body");
    }

    private static IllegalArgumentException invalidKey() {
        return new IllegalArgumentException("SQL session open requires one bounded Idempotency-Key");
    }

    private static SqlSessionRevisionResponse receipt(SqlSessionState state) {
        return new SqlSessionRevisionResponse(state.selection().sessionId(), state.selection().revision(),
                state.properties(), state.expiresAt());
    }

    private static Response noStore(Response.ResponseBuilder response) {
        return response.header("Cache-Control", "no-store").header("Referrer-Policy", "no-referrer").build();
    }
}
