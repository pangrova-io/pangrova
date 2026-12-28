package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.coordination.api.provider.CoordinationProvider;
import org.pangrova.persistence.coordination.api.provider.CoordinationProviderFactory;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;

/** Opens the selected membership and lease backend for the lifetime of this Coordinator. */
final class CoordinatorLeaseBootstrap {
    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorLeaseBootstrap.class);
    private static final String PREFIX = "pangrova.coordination.lease.";

    private CoordinatorLeaseBootstrap() {}

    /** Meta owns maintenance leadership. Query control and scheduled table maintenance still use SQL fences. */
    static Optional<CoordinationProvider> forMetadata(DataSource dataSource, CoordinatorDeploymentRole role,
            boolean meta, boolean streaming) {
        if (meta && role == CoordinatorDeploymentRole.MAINTENANCE && !streaming) {
            if (System.getProperty(PREFIX + "backend") != null) {
                throw new IllegalStateException(
                        "A Meta maintenance process without table scheduling cannot select a control lease backend");
            }
            return Optional.empty();
        }
        if (!meta) return Optional.of(resolve(dataSource));
        var factory = select(System.getProperty(PREFIX + "backend", "jdbc"), installed());
        var provider = Objects.requireNonNull(factory.openLeases(dataSource, settings(factory)), "control leases");
        if (provider instanceof CoordinationProvider.WithRegistry) {
            var failure = new IllegalStateException("Meta owns Coordinator membership");
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, provider);
            throw failure;
        }
        return Optional.of(provider);
    }

    private static Iterable<CoordinationProviderFactory> installed() {
        return ServiceLoader.load(CoordinationProviderFactory.class, CoordinatorLeaseBootstrap.class.getClassLoader());
    }

    static CoordinationProvider.WithRegistry resolve(DataSource dataSource) {
        return open(dataSource, System.getProperty(PREFIX + "backend", "jdbc"), installed());
    }

    static CoordinationProvider.WithRegistry open(DataSource source, String backend,
            Iterable<CoordinationProviderFactory> factories) {
        var factory = select(backend, factories);
        return Objects.requireNonNull(factory.open(source, settings(factory)), "coordination provider");
    }

    private static java.util.function.Function<String, String> settings(CoordinationProviderFactory factory) {
        return key -> System.getProperty(PREFIX + factory.id() + "." + key);
    }

    private static CoordinationProviderFactory select(String backend, Iterable<CoordinationProviderFactory> factories) {
        Map<String, CoordinationProviderFactory> names = new HashMap<>();
        for (var factory : factories) {
            if (factory.apiVersion() != CoordinationProviderFactory.API_VERSION) {
                throw new IllegalStateException("Unsupported coordination provider API version: " + factory.id());
            }
            register(names, factory.id(), factory);
            for (String alias : factory.aliases()) {
                register(names, alias, factory);
            }
        }
        var chosen = names.get(backend.trim().toLowerCase(Locale.ROOT));
        if (chosen == null) {
            throw new IllegalArgumentException("Unknown coordination lease backend: " + backend
                    + ". Installed provider IDs and aliases: " + new java.util.TreeSet<>(names.keySet()));
        }
        LOG.info("event=distributed_lease_selected backend={}", chosen.id());
        return chosen;
    }

    private static void register(Map<String, CoordinationProviderFactory> names, String id,
                                 CoordinationProviderFactory factory) {
        if (id == null || !id.matches("[a-z][a-z0-9-]*") || names.putIfAbsent(id, factory) != null) {
            throw new IllegalArgumentException("Invalid or duplicate coordination provider ID: " + id);
        }
    }
}
