package org.pangrova.server.coordinator.testinfra;

import org.pangrova.coordinator.testinfra.SignedOidcIssuer;

import org.junit.jupiter.api.AfterEach;
import org.pangrova.testing.testkit.ContainerTestBase;
import net.jqwik.api.lifecycle.AfterProperty;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.server.coordinator.bootstrap.MetaCoordinatorFixture;

import java.nio.file.Files;
import java.util.Map;
import java.util.UUID;

/** Owns a real OIDC issuer only for tests that configure secured coordinator assembly. */
public abstract class SignedOidcCoordinatorTestBase extends ContainerTestBase {
    private SignedOidcIssuer issuer;
    private MetaCoordinatorFixture deployment;

    public static CoordinatorBootstrapConfig.SecurityConfig oauth(String issuer, String audience, String peerKey) {
        var login = new CoordinatorBootstrapConfig.SecurityConfig("OAUTH2",
                "signed-bootstrap-internal-service-credential", Map.of("issuerUri", issuer, "audience", audience));
        return new CoordinatorBootstrapConfig.SecurityConfig(login.clientAuthenticator(), login.internalAuthSecret(),
                login.authenticatorProperties(), peerKey);
    }

    /** Starts the test-owned issuer lazily and returns its real discovery URI. */
    protected String issuerUri() {
        if (issuer == null) {
            try {
                issuer = new SignedOidcIssuer();
            } catch (Exception failure) {
                throw new IllegalStateException("Cannot start signed OIDC test issuer", failure);
            }
        }
        return issuer.uri();
    }

    /** Configures real HTTP control authentication without granting query permissions or enabling tenancy. */
    protected CoordinatorBootstrapConfig withControlAuthentication(CoordinatorBootstrapConfig original) {
        var flags = original.featureFlags();
        var securedFlags = new CoordinatorBootstrapConfig.FeatureFlags(flags.observability(), true,
                flags.streaming(), flags.governance(), flags.resilience(), flags.tenant(), flags.operations(),
                flags.speculation(), flags.cacheWriteback(), flags.indexing(),
                flags.embedding(), flags.ddlLeaderRouting(), flags.shuffleMode(), flags.shuffleEndpoints(),
                flags.shuffleProvider(), flags.shuffleProviderSettings());
        var security = oauth(issuerUri(), "bootstrap-tests", UUID.randomUUID().toString());
        return SecuredCoordinatorFixtures.withAuthority(new CoordinatorBootstrapConfig(
                loopbackCore(original.core()), securedFlags, original.query(), original.transport(), original.workerHealth(), security, original.observabilityBootstrapConfig()));
    }

    /** Starts the real secured pipeline with an explicit active tenant and signed subject. */
    protected CoordinatorBootstrap startAuthorizedCoordinator(CoordinatorBootstrapConfig original) {
        return startAuthorizedCoordinator(original, 10);
    }

    protected CoordinatorBootstrap startAuthorizedCoordinator(
            CoordinatorBootstrapConfig original, int concurrency) {
        var flags = original.featureFlags();
        var securedFlags = new CoordinatorBootstrapConfig.FeatureFlags(flags.observability(), true,
                flags.streaming(), flags.governance(), flags.resilience(), true, flags.operations(),
                flags.speculation(), flags.cacheWriteback(), flags.indexing(),
                flags.embedding(), flags.ddlLeaderRouting(), flags.shuffleMode(), flags.shuffleEndpoints(),
                flags.shuffleProvider(), flags.shuffleProviderSettings());
        var security = oauth(issuerUri(), "bootstrap-tests", UUID.randomUUID().toString());
        var config = SecuredCoordinatorFixtures.withAuthority(new CoordinatorBootstrapConfig(
                loopbackCore(original.core()), securedFlags, original.query(), original.transport(), original.workerHealth(), security, original.observabilityBootstrapConfig()));
        try {
            if (deployment != null) throw new IllegalStateException("The fixture already holds a selected authority");
            deployment = new MetaCoordinatorFixture(Files.createTempDirectory("signed-query-"), concurrency, false);
            return deployment.start(config);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Coordinator startup interrupted", interrupted);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot enroll the secured Coordinator", failure);
        }
    }

    private static CoordinatorBootstrapConfig.CoreConfig loopbackCore(CoordinatorBootstrapConfig.CoreConfig core) {
        return new CoordinatorBootstrapConfig.CoreConfig(core.coordinatorId(), core.httpPort(), core.shutdownTimeoutMs(),
                core.role(), "127.0.0.1");
    }

    /** Signs a request for the exact issuer/audience configured above. */
    protected String authorizationHeader() throws Exception {
        issuerUri();
        return "Bearer " + issuer.token("bootstrap-tests", true, "lake-owner");
    }

    /** Stops the issuer after the subclass has closed its coordinator. */
    @AfterEach
    @AfterProperty
    protected void closeOidcIssuer() throws Exception {
        try (var selected = deployment) {
            deployment = null;
        } finally {
            if (issuer != null) {
                issuer.close();
                issuer = null;
            }
        }
    }
}
