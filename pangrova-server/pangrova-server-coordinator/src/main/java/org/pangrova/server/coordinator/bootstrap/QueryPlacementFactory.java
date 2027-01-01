package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.scheduler.api.placement.WorkerSelectionStrategyFactory;
import org.pangrova.scheduler.placement.TaskScheduler;

import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;

/** Selects the configured placement strategy and binds tenant eligibility. */
final class QueryPlacementFactory {
    private QueryPlacementFactory() {}

    /** Meta currently attests membership and query limits without a dedicated resource pool. */
    static TaskScheduler createShared(String providerId) {
        return createShared(providerId, ServiceLoader.load(WorkerSelectionStrategyFactory.class,
                QueryPlacementFactory.class.getClassLoader()));
    }

    static TaskScheduler createShared(String providerId,
            Iterable<WorkerSelectionStrategyFactory> factories) {
        var installed = new HashMap<String, WorkerSelectionStrategyFactory>();
        for (var candidate : factories) {
            String id = candidate.providerId();
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("Placement factory providerId must not be blank");
            }
            if (candidate.apiVersion() != WorkerSelectionStrategyFactory.API_VERSION) {
                throw new IllegalArgumentException("Unsupported placement API version for " + id);
            }
            if (installed.putIfAbsent(id, candidate) != null) {
                throw new IllegalArgumentException("Duplicate placement provider: " + id);
            }
        }
        var factory = installed.get(providerId);
        if (factory == null) {
            throw new IllegalArgumentException("Unknown placement provider: " + providerId
                    + ". Installed: " + installed.keySet());
        }
        return new TaskScheduler(Objects.requireNonNull(factory.create(), "strategy"), tenantId -> Optional.empty());
    }
}
