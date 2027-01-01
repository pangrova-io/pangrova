package org.pangrova.server.coordinator.testinfra;

import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;

/** Supplies internal test authentication without selecting a metadata backend. */
public final class SecuredCoordinatorFixtures {
    private SecuredCoordinatorFixtures() {}

    /** Preserves feature intent while adding the mandatory live-bootstrap security dependencies. */
    public static CoordinatorBootstrapConfig withAuthority(CoordinatorBootstrapConfig config) {
        var flags = config.featureFlags();
        boolean secureQuery = config.role().isQuery();
        var persistent = new CoordinatorBootstrapConfig.FeatureFlags(
                flags.observability(), flags.security() || secureQuery,
                flags.streaming(), flags.governance(), flags.resilience(), flags.tenant(), flags.operations(),
                flags.speculation(), flags.cacheWriteback(), flags.indexing(),
                flags.embedding(), flags.ddlLeaderRouting(), flags.shuffleMode(), flags.shuffleEndpoints(),
                flags.shuffleProvider(), flags.shuffleProviderSettings());
        var security = config.securityConfig();
        if (secureQuery && security == null) {
            security = new CoordinatorBootstrapConfig.SecurityConfig(
                    "NOOP",
                    "test-internal-service-secret", java.util.Map.of());
        } else if (secureQuery && (security.internalAuthSecret() == null
                || security.internalAuthSecret().isBlank())) {
            security = new CoordinatorBootstrapConfig.SecurityConfig(
                    security.requireAuthenticator(), "test-internal-service-secret",
                    security.authenticatorProperties());
        }
        if (persistent.equals(flags) && security == config.securityConfig()) {
            return config;
        }
        return new CoordinatorBootstrapConfig(config.core(), persistent, config.query(), config.transport(),
                config.workerHealth(), security, config.observabilityBootstrapConfig(), config.indexBasePath(),
                config.indexingConfig(), config.artifactDispatchSettings(), config.artifactPublicationSettings(),
                config.trainingDatasetSourceReadBytesPerTask(), config.realtimeEventIoBudget(), config.datasetMediaCache());
    }
}
