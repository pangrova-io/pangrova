package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.CoordinatorOptions;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;

/** Resolves the single trusted configured deployment before any coordinator resource starts. */
final class CoordinatorCompactionDeployments {
    private static final String DISABLED = "disabled";
    private static final String PROPERTY_PREFIX = "coordinator.compaction.deployment.properties.";

    private CoordinatorCompactionDeployments() {}

    static Optional<CoordinatorCompactionDeployment> prepare(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig bootstrap) {
        return prepareLaunch(configuration, bootstrap).map(CoordinatorCompactionDeploymentFactory.Launch::base);
    }

    static Optional<CoordinatorCompactionDeployment> prepare(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig bootstrap, Iterable<CoordinatorCompactionDeploymentFactory> factories) {
        return prepareLaunch(configuration, bootstrap, factories)
                .map(CoordinatorCompactionDeploymentFactory.Launch::base);
    }

    static Optional<CoordinatorCompactionDeploymentFactory.Launch> prepareLaunch(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig bootstrap) {
        return prepareLaunch(configuration, bootstrap,
                ServiceLoader.load(CoordinatorCompactionDeploymentFactory.class,
                        CoordinatorCompactionDeployments.class.getClassLoader()));
    }

    static Optional<CoordinatorCompactionDeploymentFactory.Launch> prepareLaunch(PangrovaConfiguration configuration,
            CoordinatorBootstrapConfig bootstrap, Iterable<CoordinatorCompactionDeploymentFactory> factories) {
        String selected = configuration.getString(CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER);
        var properties = properties(configuration);
        if (DISABLED.equals(selected)) {
            if (!properties.isEmpty()) {
                throw new IllegalArgumentException("Compaction deployment properties require an enabled provider");
            }
            return Optional.empty();
        }
        if (!validId(selected) || !bootstrap.role().isQuery()) {
            throw new IllegalArgumentException("Qualified compaction requires a named provider and query role");
        }
        var installed = new HashMap<String, CoordinatorCompactionDeploymentFactory>();
        for (var factory : factories) {
            String id = factory.providerId();
            if (!validId(id) || DISABLED.equals(id)
                    || factory.apiVersion() != CoordinatorCompactionDeploymentFactory.API_VERSION) {
                throw new IllegalArgumentException("Invalid compaction deployment provider identity or contract");
            }
            if (installed.putIfAbsent(id, factory) != null) {
                throw new IllegalArgumentException("Duplicate compaction deployment provider ID: " + id);
            }
        }
        var provider = installed.get(selected);
        if (provider == null) {
            throw new IllegalArgumentException("Missing configured compaction deployment provider: " + selected);
        }
        return Optional.of(Objects.requireNonNull(provider.prepareLaunch(properties, peerCredential -> {
            if (peerCredential == null || peerCredential.isBlank()
                    || peerCredential.equals(bootstrap.internalAuthSecret())) {
                throw new IllegalArgumentException("Compaction peer credential must be independently provisioned");
            }
        }), "compaction deployment provider returned no qualified deployment"));
    }

    static void requireUnconfigured(PangrovaConfiguration configuration) {
        if (!DISABLED.equals(configuration.getString(CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER))
                || !properties(configuration).isEmpty()) {
            throw new IllegalArgumentException("Explicit compaction embedding cannot also configure a provider");
        }
    }

    private static Map<String, String> properties(PangrovaConfiguration configuration) {
        var properties = new HashMap<String, String>();
        configuration.toMap().forEach((key, value) -> {
            if (key.startsWith(PROPERTY_PREFIX)) {
                String property = key.substring(PROPERTY_PREFIX.length());
                if (property.isBlank()) throw new IllegalArgumentException("Empty compaction deployment property");
                properties.put(property, value);
            }
        });
        return Map.copyOf(properties);
    }

    private static boolean validId(String id) {
        return id != null && !id.isBlank() && id.equals(id.strip());
    }
}
