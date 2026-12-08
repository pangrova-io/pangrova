package org.pangrova.coordinator.maintenance;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Policy settings for the unified GC coordinator.
 *
 * @param retention     minimum age of items before they are eligible for collection
 * @param domainPriority ordered list of domains to process (highest priority first)
 */
public record GcCoordinatorSettings(Duration retention,
        List<PhysicalGcExecutor.GcDomain> domainPriority) {

    public GcCoordinatorSettings {
        if (retention == null || retention.isNegative()) {
            throw new IllegalArgumentException("retention must not be negative");
        }
        Objects.requireNonNull(domainPriority, "domainPriority");
        if (domainPriority.isEmpty()) {
            throw new IllegalArgumentException("domainPriority must not be empty");
        }
        domainPriority = List.copyOf(domainPriority);
        if (Set.copyOf(domainPriority).size() != domainPriority.size()) {
            throw new IllegalArgumentException("domainPriority must not contain duplicates");
        }
    }

    /** Default settings: 1-hour retention, standard domain priority. */
    public static GcCoordinatorSettings defaults() {
        return new GcCoordinatorSettings(Duration.ofHours(1),
                List.of(PhysicalGcExecutor.GcDomain.INDEX,
                        PhysicalGcExecutor.GcDomain.MATERIALIZATION,
                        PhysicalGcExecutor.GcDomain.FILE,
                        PhysicalGcExecutor.GcDomain.SNAPSHOT));
    }
}
