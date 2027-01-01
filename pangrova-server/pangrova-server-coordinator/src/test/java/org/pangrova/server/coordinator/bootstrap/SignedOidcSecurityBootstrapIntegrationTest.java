package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Production configuration and bootstrap with real signed JWKS and live Meta policy changes. */
class SignedOidcSecurityBootstrapIntegrationTest {
    @Test
    void signedIdentityAndNamedGrantAreEffectiveAndShutdownFailsClosed(@TempDir Path directory) throws Exception {
        try (var fixture = new ProfileGrantFixture(directory);
             var issuer = new org.pangrova.coordinator.testinfra.SignedOidcIssuer()) {
            assertThat(fixture.create("incoming", "incoming-bucket")).isTrue();
            fixture.meta.change("incoming", true);
            var security = SecurityConfigurationLoader.load(PangrovaConfiguration.fromYaml(Map.of(
                    "security.enabled", "true", "security.auth.type", "OAUTH2",
                    "security.auth.properties.issuer-uri", issuer.uri(),
                    "security.auth.properties.audience", "pangrova")));
            var bootstrap = new SecurityBootstrap(configWith(security), fixture.meta::authorization);
            try {
                bootstrap.start();
                assertThat(bootstrap.isHealthy()).isTrue();
                var manager = bootstrap.authenticationManager();
                var result = manager.authenticate(request(issuer.token("pangrova", true)));
                assertThat(result.success()).isTrue();
                assertThat(result.userIdentity().principal()).isEqualTo("alice");
                assertThat(result.userIdentity().groups()).containsExactly("directory-analysts");
                assertThatCode(() -> bootstrap.accessControl().checkCanReadStorageProfile(
                        result.userIdentity(), "incoming")).doesNotThrowAnyException();
                assertThatThrownBy(() -> bootstrap.accessControl().checkCanManageStorageProfile(
                        result.userIdentity(), "incoming"))
                        .isInstanceOf(AuthorizationDeniedException.class);
                fixture.meta.change("incoming", false);
                assertThatThrownBy(() -> bootstrap.accessControl().checkCanReadStorageProfile(
                        result.userIdentity(), "incoming"))
                        .isInstanceOf(AuthorizationDeniedException.class);
                assertThat(manager.authenticate(request(issuer.token("another-audience", true))).success()).isFalse();
                for (int attempt = 0; attempt < 8; attempt++) {
                    assertThat(manager.authenticate(request(issuer.token("pangrova", false))).success()).isFalse();
                }
                assertThat(manager.authenticate(request(issuer.token("pangrova", true))).success()).isTrue();
                bootstrap.shutdown();
                assertThat(bootstrap.isHealthy()).isFalse();
                assertThat(manager.authenticate(request(issuer.token("pangrova", true))).success()).isFalse();
            } finally {
                bootstrap.shutdown();
            }
        }
    }

    private static AuthenticationRequest request(String token) {
        return new AuthenticationRequest(null, null, token, null, Map.of(), "127.0.0.1");
    }

    private static CoordinatorBootstrapConfig configWith(CoordinatorBootstrapConfig.SecurityConfig security) {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig("signed-oidc", 0, 30_000, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(), CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), security, null);
    }

}
