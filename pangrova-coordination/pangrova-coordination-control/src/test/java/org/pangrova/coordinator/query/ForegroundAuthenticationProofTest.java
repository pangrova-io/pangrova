package org.pangrova.coordinator.query;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryAdmission;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundSessionRevision;
import org.pangrova.security.auth.BypassAuthenticator;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.security.authentication.AuthenticationManager;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ForegroundAuthenticationProofTest {
    @Test
    void originalSignedIdentityIsNotAReusableCallerMintedCredential() throws Exception {
        try (var signedIssuer = new SignedOidcIssuer()) {
            var oauth = new OAuth2Authenticator();
            oauth.init(Map.of("issuerUri", signedIssuer.uri(), "audience", "pangrova"));
            var bypass = new BypassAuthenticator();
            bypass.init(Map.of("bypass.enabled", "true"));
            try (var actual = new AuthenticationManager(List.of(oauth, bypass));
                    var another = new AuthenticationManager(List.of(bypass))) {
                var valid = actual.authenticateForeground(request(signedIssuer.token("pangrova", true)));
                assertThat(valid.result().success()).isTrue();
                var proof = valid.proof().orElseThrow();
                var request = new ForegroundQueryRequest("query1", "alice",
                        Optional.of(new ForegroundSessionRevision(UUID.randomUUID(), 0)), "a".repeat(64));
                var admission = new ForegroundQueryAdmission(request, "tenant", "b".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(proof, admission))
                        .isInstanceOf(SecurityException.class);
                proof.bindRequest(request);
                proof.bindAdmission(admission);
                assertThat(actual.requireIssuedForegroundProof(proof, admission))
                        .isEqualTo(valid.result().userIdentity());
                var moved = new ForegroundQueryAdmission(
                        request, "another-tenant", "c".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(proof, moved))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> proof.bindAdmission(moved)).isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> proof.bindRequest(new ForegroundQueryRequest(
                        "query2", "alice", request.selection(), "a".repeat(64))))
                        .isInstanceOf(SecurityException.class);
                ForegroundAuthenticationProof forged = new ForegroundAuthenticationProof() {
                    @Override public org.pangrova.security.api.identity.UserIdentity identity() {
                        return valid.result().userIdentity();
                    }
                    @Override public void bindRequest(ForegroundQueryRequest ignored) {}
                    @Override public void bindAdmission(ForegroundQueryAdmission ignored) {}
                    @Override public void bindSessionRequest(ForegroundSqlSessionRequest ignored) {}
                };
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(forged, admission))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> another.requireIssuedForegroundProof(proof, admission))
                        .isInstanceOf(SecurityException.class);
                assertThat(actual.authenticateForeground(request(signedIssuer.token("wrong", true))).proof()).isEmpty();
                assertThat(actual.authenticateForeground(request(signedIssuer.token("pangrova", false))).proof())
                        .isEmpty();
                assertThat(actual.authenticateForeground(request(null)).proof()).isEmpty();
                actual.close();
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(proof, admission))
                        .isInstanceOf(SecurityException.class);
            }
        }
    }

    @Test
    void catalogMutationPinsOneIssuedSessionAndOneTenant() throws Exception {
        try (var issuer = new SignedOidcIssuer();
                var actual = manager(issuer);
                var another = manager(issuer)) {
            var authenticated = actual.authenticateForeground(request(issuer.token("pangrova", true)));
            var proof = authenticated.proof().orElseThrow();
            var session = new ForegroundSessionRevision(UUID.randomUUID(), 0);
            var original = new ForegroundQueryRequest("ddl", "alice", Optional.of(session), "a".repeat(64));
            assertThatThrownBy(() -> another.reserveCatalogQuery(proof, "ddl", "tenant"))
                    .isInstanceOf(SecurityException.class);
            assertThat(actual.reserveCatalogQuery(proof, "ddl", "tenant"))
                    .isEqualTo(authenticated.result().userIdentity());
            assertThatThrownBy(() -> actual.reserveCatalogQuery(proof, "ddl", "tenant"))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> proof.bindRequest(original)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> another.bindCatalogSession(proof, "ddl", session))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> actual.bindCatalogSession(proof, "other", session))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> actual.bindCatalogSession(proof, "ddl",
                    new ForegroundSessionRevision(session.sessionId(), 1))).isInstanceOf(SecurityException.class);
            actual.bindCatalogSession(proof, "ddl", session);
            var other = new ForegroundSessionRevision(UUID.randomUUID(), 0);
            assertThatThrownBy(() -> actual.bindCatalogSession(proof, "ddl", other))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> proof.bindRequest(new ForegroundQueryRequest(
                    "ddl", "alice", Optional.of(other), original.rawSha256()))).isInstanceOf(SecurityException.class);
            proof.bindRequest(original);
            assertThatThrownBy(() -> proof.bindAdmission(new ForegroundQueryAdmission(
                    original, "other", "b".repeat(64)))).isInstanceOf(SecurityException.class);
            var accepted = new ForegroundQueryAdmission(original, "tenant", "b".repeat(64));
            proof.bindAdmission(accepted);
            assertThat(actual.requireIssuedForegroundProof(proof, accepted)).isEqualTo(proof.identity());
        }
    }

    @Test
    void ordinaryQueryAndSqlSessionCannotExchangeProofsForTheSameQueryId() throws Exception {
        try (var issuer = new SignedOidcIssuer();
                var actual = manager(issuer);
                var another = manager(issuer)) {
            var authenticated = actual.authenticateForeground(request(issuer.token("pangrova", true)));
            var ordinary = authenticated.proof().orElseThrow();
            var raw = Sha256Digests.sha256Hex("SELECT 1");
            var query = new ForegroundQueryRequest("same-query", "alice", Optional.empty(), raw);
            var scoped = Sha256Digests.sha256Hex("pangrova-ordinary-query-v1\0tenant\0" + raw);
            var admission = new ForegroundQueryAdmission(query, "tenant", scoped);
            var selection = new ForegroundSessionRevision(UUID.randomUUID(), 2);
            var selected = new ForegroundQueryRequest(query.queryId(), query.principal(),
                    Optional.of(selection), raw);
            // Keep every other field fixed to detect a check that compares only the query and digests.
            var swapped = new ForegroundQueryAdmission(selected, "tenant", scoped);
            ordinary.bindRequest(query);
            assertThatThrownBy(() -> ordinary.bindAdmission(swapped)).isInstanceOf(SecurityException.class);
            ordinary.bindAdmission(admission);
            assertThat(actual.requireIssuedForegroundProof(ordinary, admission))
                    .isEqualTo(authenticated.result().userIdentity());
            assertThatThrownBy(() -> actual.requireIssuedForegroundProof(ordinary, swapped))
                    .isInstanceOf(SecurityException.class);
            var moved = new ForegroundQueryAdmission(query, "another-tenant", scoped);
            assertThatThrownBy(() -> actual.requireIssuedForegroundProof(ordinary, moved))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> another.requireIssuedForegroundProof(ordinary, admission))
                    .isInstanceOf(SecurityException.class);

            var sessionProof = actual.authenticateForeground(request(issuer.token("pangrova", true)))
                    .proof().orElseThrow();
            sessionProof.bindRequest(selected);
            assertThatThrownBy(() -> sessionProof.bindAdmission(admission)).isInstanceOf(SecurityException.class);
            var state = new SqlSessionState(new SqlSessionState.Owner("tenant", "alice"),
                    new SqlSessionState.Selection(selection.sessionId(), selection.revision()),
                    Map.of(), Instant.now().plusSeconds(60));
            var fingerprint = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0tenant\0"
                    + selection.sessionId() + "\0" + selection.revision() + "\0" + raw);
            var sql = new SqlSessionAdmission(query.queryId(), state, Map.of(), Optional.of(sessionProof),
                    raw, fingerprint);
            var binding = sql.foregroundBinding();
            assertThat(binding.request()).isEqualTo(selected);
            sessionProof.bindAdmission(binding);
            assertThat(actual.requireIssuedForegroundProof(sessionProof, binding)).isEqualTo(sessionProof.identity());
            assertThatThrownBy(() -> actual.requireIssuedForegroundProof(sessionProof, admission))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> actual.requireIssuedForegroundProof(ordinary, binding))
                    .isInstanceOf(SecurityException.class);
        }
    }

    @Test
    void malformedSelectionAndMissingRequestBindingCannotBecomeOrdinary() {
        var raw = Sha256Digests.sha256Hex("SELECT 1");
        assertThatThrownBy(() -> new ForegroundQueryRequest("q", "alice", null, raw))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ForegroundQueryRequest("q", "alice", Optional.empty(), "0".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ForegroundSessionRevision(null, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ForegroundSessionRevision(new UUID(0, 0), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ForegroundSessionRevision(UUID.randomUUID(), -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ForegroundSessionRevision(UUID.randomUUID(), SqlSessionState.MAX_REVISION + 1))
                .isInstanceOf(IllegalArgumentException.class);
        var query = new ForegroundQueryRequest("q", "alice", Optional.empty(), raw);
        assertThatThrownBy(() -> new ForegroundQueryAdmission(query, "tenant", "0".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static AuthenticationManager manager(SignedOidcIssuer issuer) {
        var oauth = new OAuth2Authenticator();
        oauth.init(Map.of("issuerUri", issuer.uri(), "audience", "pangrova"));
        return new AuthenticationManager(List.of(oauth));
    }

    @Test
    void actualSignedSqlSessionProofIsOneExactOperationNotAQueryOrDifferentTenant() throws Exception {
        try (var signedIssuer = new SignedOidcIssuer()) {
            var oauth = new OAuth2Authenticator();
            oauth.init(Map.of("issuerUri", signedIssuer.uri(), "audience", "pangrova"));
            try (var actual = new AuthenticationManager(List.of(oauth))) {
                var valid = actual.authenticateForeground(request(signedIssuer.token("pangrova", true)));
                var proof = valid.proof().orElseThrow();
                var open = new ForegroundAuthenticationProof.ForegroundSqlSessionRequest("tenant", "alice",
                        ForegroundAuthenticationProof.SessionOperation.OPEN, "a".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundSessionProof(proof, open))
                        .isInstanceOf(SecurityException.class);
                proof.bindSessionRequest(open);
                assertThat(actual.requireIssuedForegroundSessionProof(proof, open)).isEqualTo(valid.result().userIdentity());
                var moved = new ForegroundAuthenticationProof.ForegroundSqlSessionRequest("another-tenant", "alice",
                        ForegroundAuthenticationProof.SessionOperation.OPEN, "a".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundSessionProof(proof, moved))
                        .isInstanceOf(SecurityException.class);
                var closed = new ForegroundAuthenticationProof.ForegroundSqlSessionRequest("tenant", "alice",
                        ForegroundAuthenticationProof.SessionOperation.CLOSE, "b".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundSessionProof(proof, closed))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> proof.bindSessionRequest(closed)).isInstanceOf(SecurityException.class);
                var query = new ForegroundQueryRequest("query", "alice",
                        Optional.of(new ForegroundSessionRevision(UUID.randomUUID(), 0)), "a".repeat(64));
                assertThatThrownBy(() -> proof.bindRequest(query)).isInstanceOf(SecurityException.class);
                var queryProof = actual.authenticateForeground(request(signedIssuer.token("pangrova", true)))
                        .proof().orElseThrow();
                queryProof.bindRequest(query);
                assertThatThrownBy(() -> queryProof.bindSessionRequest(open)).isInstanceOf(SecurityException.class);
            }
        }
    }

    private static AuthenticationRequest request(String token) {
        return new AuthenticationRequest(null, null, token, null, Map.of(), "127.0.0.1");
    }
}
