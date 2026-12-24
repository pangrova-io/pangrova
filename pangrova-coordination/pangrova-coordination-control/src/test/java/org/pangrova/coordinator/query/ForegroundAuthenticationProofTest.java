package org.pangrova.coordinator.query;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.auth.BypassAuthenticator;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.security.authentication.AuthenticationManager;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;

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
                var request = new ForegroundAuthenticationProof.ForegroundQueryRequest("query1", "alice",
                        UUID.randomUUID(), 0, "a".repeat(64));
                var admission = new ForegroundAuthenticationProof.ForegroundQueryAdmission(request, "tenant", "b".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(proof, admission))
                        .isInstanceOf(SecurityException.class);
                proof.bindRequest(request);
                proof.bindAdmission(admission);
                assertThat(actual.requireIssuedForegroundProof(proof, admission))
                        .isEqualTo(valid.result().userIdentity());
                var moved = new ForegroundAuthenticationProof.ForegroundQueryAdmission(
                        request, "another-tenant", "c".repeat(64));
                assertThatThrownBy(() -> actual.requireIssuedForegroundProof(proof, moved))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> proof.bindAdmission(moved)).isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                        "query2", "alice", request.sessionId(), 0, "a".repeat(64))))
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
                var query = new ForegroundAuthenticationProof.ForegroundQueryRequest("query", "alice",
                        UUID.randomUUID(), 0, "a".repeat(64));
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
