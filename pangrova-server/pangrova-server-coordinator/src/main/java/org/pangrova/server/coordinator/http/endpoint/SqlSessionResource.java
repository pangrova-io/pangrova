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
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.authentication.AuthenticationManager;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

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

    /** Select once per authenticated HTTP operation. Never reinterpret membership as a query quota. */
    @FunctionalInterface
    public interface TenantMembership {
        ActiveTenant resolve(UserIdentity authenticated);
    }

    /** The same selected tenant must remain publishable throughout the operation. */
    public static final class ActiveTenant {
        private final SqlSessionState.Owner owner;
        private final Runnable validate;
        private final Function<SqlSessionState.Open, SqlSessionState> open;
        private final Function<UUID, SqlSessionState> head;
        private final Function<SqlSessionState.ReceiptKey, Optional<SqlSessionState>> receipt;
        private final Consumer<UUID> close;

        /** Bind each operation once so a request cannot supply a different owner or obtain the store. */
        public ActiveTenant(SqlSessionState.Owner owner, SqlSessionStore store, Runnable validate) {
            this.owner = Objects.requireNonNull(owner, "session owner");
            Objects.requireNonNull(store, "SQL session store");
            this.validate = Objects.requireNonNull(validate, "membership check");
            open = request -> store.openOrReplay(owner, request);
            head = id -> store.activeHead(owner, id);
            receipt = key -> store.mutationReceipt(owner, key);
            close = id -> store.close(owner, id);
        }

        private void requireCurrent() {
            validate.run();
        }
    }

    private final TenantMembership tenants;
    private final AuthenticationManager authentication;

    public SqlSessionResource(TenantMembership tenants, AuthenticationManager authentication) {
        this.tenants = Objects.requireNonNull(tenants, "tenant resolver");
        this.authentication = Objects.requireNonNull(authentication, "original authentication issuer");
    }

    /** A REST catalog mutation owns its short-lived session, including cleanup on rejection. */
    void withCatalogSession(ContainerRequestContext context, String tenantId, String queryId,
            Consumer<SqlSessionState.Selection> submit) {
        if (!(context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY)
                instanceof ForegroundAuthenticationProof proof)) {
            throw new AuthenticationRequiredException("Catalog changes require foreground authentication");
        }
        var user = authentication.reserveCatalogQuery(proof, queryId, tenantId);
        var active = tenants.resolve(user);
        var claim = user.attributes().get("tenant_id");
        if (!user.equals(context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY))
                || !user.principal().equals(active.owner.principal()) || !tenantId.equals(active.owner.tenantId())
                || claim != null && !claim.equals(tenantId)) {
            throw new AuthorizationDeniedException("Catalog session identity changed");
        }
        active.requireCurrent();
        var request = new SqlSessionState.Open(Sha256Digests.sha256Hex(UUID.randomUUID().toString()),
                java.util.Map.of(), java.time.Duration.ofMinutes(2).toMillis());
        var session = active.open.apply(request);
        if (!active.owner.equals(session.owner()) || session.selection().revision() != 0
                || !session.properties().isEmpty()) {
            throw new AuthorizationDeniedException("Unexpected catalog session admission");
        }
        try (SessionClose close = () -> active.close.accept(session.selection().sessionId())) {
            active.requireCurrent();
            authentication.bindCatalogSession(proof, queryId,
                    new ForegroundAuthenticationProof.ForegroundSessionRevision(session.selection().sessionId(), 0));
            submit.accept(session.selection());
        }
    }

    @FunctionalInterface
    private interface SessionClose extends AutoCloseable {
        @Override void close();
    }

    /** Uses a client key and returns the immutable revision-zero receipt, not the latest head. */
    @POST
    public Response open(InputStream body, @HeaderParam("Idempotency-Key") List<String> keys,
            @Context ContainerRequestContext context) {
        return authorize(context, () -> parseOpen(body, keys), SqlSessionForegroundRequests::open,
                (access, request) -> Response.ok(receipt(access.open.apply(request))));
    }

    /** An active head is only a discovery receipt; submission must still admit its exact revision. */
    @GET
    @Path("/{sessionId}")
    public Response activeHead(@PathParam("sessionId") String sessionId, @Context ContainerRequestContext context) {
        return authorize(context, () -> canonicalUuid(sessionId), SqlSessionForegroundRequests::activeHead,
                (access, session) -> Response.ok(receipt(access.head.apply(session))));
    }

    /** Replays a specific accepted SET operation, even after a later revision or closure. */
    @GET
    @Path("/{sessionId}/receipts/{queryId}")
    public Response assignmentReceipt(@PathParam("sessionId") String sessionId, @PathParam("queryId") String queryId,
            @Context ContainerRequestContext context) {
        return authorize(context,
                () -> new SqlSessionState.ReceiptKey(canonicalUuid(sessionId), canonicalUuid(queryId).toString()),
                SqlSessionForegroundRequests::assignmentReceipt, (access, key) -> {
                    var accepted = access.receipt.apply(key)
                            .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
                    return Response.ok(receipt(accepted));
                });
    }

    /** Monotonic closure is idempotent and never cancels already admitted queries. */
    @DELETE
    @Path("/{sessionId}")
    public Response close(@PathParam("sessionId") String sessionId, @Context ContainerRequestContext context) {
        return authorize(context, () -> canonicalUuid(sessionId), SqlSessionForegroundRequests::close,
                (access, session) -> {
                    access.close.accept(session);
                    return Response.noContent();
                });
    }

    private void requireForeground(UserIdentity user, ForegroundAuthenticationProof proof,
            ForegroundAuthenticationProof.ForegroundSqlSessionRequest exact) {
        try {
            var actual = authentication.requireIssuedForegroundSessionProof(proof, exact);
            if (!actual.equals(user)) {
                throw new SecurityException("Different original authenticated identity");
            }
        } catch (SecurityException invalid) {
            throw new AuthenticationRequiredException("Original foreground SQL session authentication is unavailable");
        }
    }

    private <T> Response authorize(ContainerRequestContext context, Supplier<T> parse,
            BiFunction<SqlSessionState.Owner, T, ForegroundAuthenticationProof.ForegroundSqlSessionRequest> bind,
            BiFunction<ActiveTenant, T, Response.ResponseBuilder> operation) {
        Object property = context == null ? null : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()
                || !(context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY)
                        instanceof ForegroundAuthenticationProof proof) || !user.equals(proof.identity())) {
            throw new AuthenticationRequiredException("SQL session requires the original foreground authentication");
        }
        var tenant = tenants.resolve(user);
        tenant.requireCurrent();
        var owner = tenant.owner;
        String claim = user.attributes().get("tenant_id");
        if (!owner.principal().equals(user.principal()) || claim != null && !claim.equals(owner.tenantId())) {
            throw new AuthorizationDeniedException("Active tenant membership is required");
        }
        T request = parse.get();
        var exact = bind.apply(owner, request);
        try {
            proof.bindSessionRequest(exact);
        } catch (SecurityException invalid) {
            throw new AuthenticationRequiredException("Original foreground SQL session authentication is unavailable");
        }
        // Parsing can block on a client. Never restart an expired proof or bind a second request.
        requireForeground(user, proof, exact);
        tenant.requireCurrent();
        Response.ResponseBuilder response;
        try {
            response = operation.apply(tenant, request);
        } catch (SqlSessionException | QueryRejectedException failure) {
            // A lost membership observation is not proof that the session is missing.
            tenant.requireCurrent();
            throw failure;
        }
        requireForeground(user, proof, exact);
        tenant.requireCurrent();
        return noStore(response);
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
        properties.properties().forEach(entry -> {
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
