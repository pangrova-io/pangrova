package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase;

import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaAuthorityConfigurationIntegrationTest {
    @TempDir Path directory;

    @Test
    void configuredCredentialsPersistOriginalOwnershipAcrossTwoEnrollments() throws Exception {
        try (var issuer = new SignedOidcIssuer();
             var authority = new MetaCoordinatorFixture(directory, 1, false)) {
            var peerKey = UUID.randomUUID().toString();
            var writer = authority.start(config("writer", issuer, peerKey));
            String id = CoordinatorStatementCrashRecoveryTest.submitUnconsumed(writer, issuer);
            var saved = CoordinatorStatementCrashRecoveryTest.ownership(writer, id).getOwner();
            assertThat(saved.getRetired()).isFalse();
            writer.shutdown();
            var reader = authority.start(config("reader", issuer, peerKey));
            var current = CoordinatorStatementCrashRecoveryTest.ownership(reader, id).getOwner();
            assertThat(current.getRetired()).isTrue();
            assertThat(current.getAnchor().getExecutionId()).isEqualTo(id);
            assertThat(current.getCoordinatorWork().getToken()).isEqualTo(saved.getCoordinatorWork().getToken());
            assertThat(current.getCoordinatorWork().getExited()).isTrue();
        }
    }

    @Test
    void wrongServerIdentityCannotAuthorizeAnyAnonymousConnection() throws Exception {
        try (var issuer = new SignedOidcIssuer();
             var authority = new MetaCoordinatorFixture(directory, 1, false)) {
            var config = config("wrong-peer", issuer, UUID.randomUUID().toString());
            assertThatThrownBy(() -> authority.start(config, settings -> {
                String key = "meta.client.peer-certificate-sha256";
                String original = settings.get(key);
                assertThat(original).matches("[0-9a-f]{64}");
                settings.put(key, (original.startsWith("1") ? "2" : "1") + original.substring(1));
            })).isInstanceOf(java.util.concurrent.ExecutionException.class)
                    .hasStackTraceContaining("Meta peer identity does not match trusted directory");
        }
    }

    private static CoordinatorBootstrapConfig config(String id, SignedOidcIssuer issuer, String peerKey) {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(id, 0, 30_000, CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, true, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(), CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                SignedOidcCoordinatorTestBase.oauth(issuer.uri(), "pangrova", peerKey), null);
    }
}
