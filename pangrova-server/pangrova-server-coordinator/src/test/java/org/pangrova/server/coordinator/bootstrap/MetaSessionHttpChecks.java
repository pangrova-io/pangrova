package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.AuthenticationResult;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionHttp;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;

import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Public HTTP assertions shared by independent authenticated hosts using one Meta authority. */
final class MetaSessionHttpChecks {
    private MetaSessionHttpChecks() {}

    private static final String ROOT = "/v1/sql-sessions";
    static final String TOKEN = "fixture-session-token";
    static final String KEY = "fixture-open-1";
    static final String OPEN = """
            {"properties":{"catalog":"warehouse","schema":"sales"},"lifetime_ms":300000}
            """;
    private static final ObjectMapper JSON = JsonMapperFactory.create();

    static SqlSessionRevisionResponse open(SqlSessionHttp first, String tenantId, String principal) throws Exception {
        var response = first.post(OPEN, KEY);
        var opened = success(response);
        assertThat(opened.revision()).isZero();
        assertThat(opened.properties()).containsExactlyInAnyOrderEntriesOf(Map.of("catalog", "warehouse", "schema", "sales"));
        assertThat(response.body()).doesNotContain(KEY, tenantId, principal);
        assertThat(success(first.post("""
                {"lifetime_ms":300000,"properties":{"schema":"sales","catalog":"warehouse"}}
                """, KEY))).isEqualTo(opened);
        assertThat(success(first.get(ROOT + "/" + opened.sessionId()))).isEqualTo(opened);
        assertError(first.post(OPEN.replace("sales", "changed"), KEY), 409, "SESSION_OPEN_CONFLICT");
        assertError(first.post(OPEN.replace("300000", "250000"), KEY), 409, "SESSION_OPEN_CONFLICT");
        // Ordinary malformed requests are rejected before a session is allocated.
        for (var body : List.of(
                "{}",
                """
                {"properties":{},"lifetime_ms":1.5}
                """,
                """
                {"properties":{"timezone":"Bad/Timezone"},"lifetime_ms":300000}
                """,
                """
                {"properties":{"locale":"bad_locale"},"lifetime_ms":300000}
                """,
                """
                {"properties":{"schema":"one","schema":"two"},"lifetime_ms":300000}
                """,
                """
                {"properties":{},"lifetime_ms":300000} {}
                """,
                """
                {"properties":{},"lifetime_ms":300000,"unrecognized":true}
                """,
                """
                {"properties":{"schema":"%s"},"lifetime_ms":300000}
                """.formatted("a".repeat(17_000)))) {
            assertError(first.post(body, "malformed-" + UUID.randomUUID()), 400, "REST_BAD_REQUEST");
        }
        assertError(first.post(OPEN, null), 400, "REST_BAD_REQUEST");
        assertError(first.post(OPEN, "ambiguous,key"), 400, "REST_BAD_REQUEST");

        return opened;
    }

    static void rejectedClaims(SqlSessionHttp wrong, UUID id) throws Exception {
        var path = ROOT + "/" + id;
        assertError(wrong.post(OPEN, KEY), 403, "SECURITY-0002");
        assertError(wrong.get(path), 403, "SECURITY-0002");
        assertError(wrong.delete(path), 403, "SECURITY-0002");
    }

    static void unauthenticated(SqlSessionResource.TenantMembership membership, String principal,
            UUID id, String operation) throws Exception {
        var authentication = new AuthenticationManager(List.of(new FixtureAuthenticator(principal, true, Map.of())));
        try (var bypass = new SqlSessionHttp(authentication, new SqlSessionResource(membership, authentication), TOKEN)) {
            var path = ROOT + "/" + id;
            assertThat(bypass.post(OPEN, "unattested-open").statusCode()).isEqualTo(401);
            assertThat(bypass.get(path).statusCode()).isEqualTo(401);
            assertThat(bypass.get(path + "/receipts/" + operation).statusCode()).isEqualTo(401);
            assertThat(bypass.delete(path).statusCode()).isEqualTo(401);
        }
    }

    static void close(SqlSessionHttp second, SqlSessionRevisionResponse opened, String queryId,
            SqlSessionRevisionResponse recovered) throws Exception {
        var head = ROOT + "/" + opened.sessionId();
        var receipt = head + "/receipts/" + queryId;
        assertThat(success(second.get(receipt))).isEqualTo(recovered);
        var closed = second.delete(head);
        assertThat(closed.statusCode()).isEqualTo(204);
        assertThat(closed.headers().firstValue("Cache-Control")).hasValue("no-store");
        assertThat(second.delete(head).statusCode()).isEqualTo(204);
        assertError(second.get(head), 404, "SESSION_UNAVAILABLE");
        assertThat(success(second.get(receipt))).isEqualTo(recovered);
        assertThat(success(second.post(OPEN, KEY))).isEqualTo(opened);
        assertError(second.get(head), 404, "SESSION_UNAVAILABLE");
    }

    static void race(SqlSessionHttp a, SqlSessionHttp b, String key, String alternate) throws Exception {
        var start = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var left = pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                return a.post(OPEN, key);
            });
            var right = pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                return b.post(alternate, key);
            });
            var one = left.get(20, TimeUnit.SECONDS);
            var two = right.get(20, TimeUnit.SECONDS);
            if (alternate.equals(OPEN)) {
                assertThat(success(one)).isEqualTo(success(two));
            } else {
                boolean first = one.statusCode() == 200;
                var winner = success(first ? one : two);
                assertError(first ? two : one, 409, "SESSION_OPEN_CONFLICT");
                assertThat(success(b.post(first ? OPEN : alternate, key))).isEqualTo(winner);
            }
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    static SqlSessionRevisionResponse success(HttpResponse<String> response) throws Exception {
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Cache-Control")).hasValue("no-store");
        assertThat(response.headers().firstValue("Referrer-Policy")).hasValue("no-referrer");
        var fields = new HashSet<String>();
        JSON.readTree(response.body()).fieldNames().forEachRemaining(fields::add);
        assertThat(fields).containsExactlyInAnyOrder("session_id", "revision", "properties", "expires_at");
        return JSON.readValue(response.body(), SqlSessionRevisionResponse.class);
    }

    static void assertError(HttpResponse<String> response, int status, String code) throws Exception {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Cache-Control")).hasValue("no-store");
        var error = JSON.readValue(response.body(), ErrorDetail.class);
        assertThat(error.errorCode()).isEqualTo(code);
        assertThat(error.stackTrace()).isNull();
    }

    private static final class FixtureAuthenticator implements Authenticator {
        private final String principal;
        private final boolean bypass;
        private final Map<String, String> attributes;

        private FixtureAuthenticator(String principal, boolean bypass, Map<String, String> attributes) {
            this.attributes = attributes;
            this.principal = principal;
            this.bypass = bypass;
        }

        @Override public boolean bypassesAuthentication() { return bypass; }
        @Override public String getName() { return "sql-session-fixture"; }
        @Override public void init(Map<String, String> config) { }
        @Override public AuthenticationResult authenticate(AuthenticationRequest request) {
            return TOKEN.equals(request.token())
                    ? AuthenticationResult.success(new UserIdentity(principal, Set.of(), attributes, Instant.EPOCH))
                    : AuthenticationResult.failure("Fixture authentication failed");
        }
        @Override public boolean supports(AuthenticationRequest request) { return request.token() != null; }
        @Override public boolean isHealthy() { return true; }
        @Override public void close() { }
    }
}
