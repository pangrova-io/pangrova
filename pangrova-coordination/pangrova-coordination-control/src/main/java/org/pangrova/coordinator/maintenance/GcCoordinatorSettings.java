package org.pangrova.coordinator.maintenance;

import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Policy settings for the unified GC coordinator.
 *
 * <p>Retention is declared per domain because each domain protects different
 * resources: one global value would either hold a domain longer than its own
 * policy or sit below a domain's protection and break the promise that domain
 * makes. A domain whose own minimum retention is shorter than its entry here is
 * declined rather than run. A domain without an entry here is never scheduled.</p>
 *
 * @param retentionByDomain minimum age the deployment promises before that domain may collect
 * @param domainPriority    ordered list of domains to process (highest priority first)
 */
public record GcCoordinatorSettings(Map<GcDomain, Duration> retentionByDomain,
        List<GcDomain> domainPriority) {

    public GcCoordinatorSettings {
        Objects.requireNonNull(retentionByDomain, "retentionByDomain");
        retentionByDomain = Map.copyOf(retentionByDomain);
        retentionByDomain.forEach((domain, retention) -> {
            if (retention == null || retention.isNegative() || retention.isZero()) {
                throw new IllegalArgumentException("retention must be positive for " + domain);
            }
        });
        Objects.requireNonNull(domainPriority, "domainPriority");
        if (domainPriority.isEmpty()) {
            throw new IllegalArgumentException("domainPriority must not be empty");
        }
        domainPriority = List.copyOf(domainPriority);
        if (Set.copyOf(domainPriority).size() != domainPriority.size()) {
            throw new IllegalArgumentException("domainPriority must not contain duplicates");
        }
        for (GcDomain domain : domainPriority) {
            if (!retentionByDomain.containsKey(domain)) {
                throw new IllegalArgumentException("Every scheduled domain needs a retention: " + domain);
            }
        }
    }

    /**
     * Returns the retention floor granted for one domain, if the domain is scheduled.
     *
     * @param domain resource domain
     * @return granted retention, or empty when the coordinator never runs this domain
     */
    public Optional<Duration> retentionFor(GcDomain domain) {
        return Optional.ofNullable(retentionByDomain.get(domain));
    }

    /**
     * Default settings for the domains that have a physical executor.
     *
     * <p>Both entries match the retention the adapting collector already applies
     * (index GC grace period and materialization {@code GcPolicy} default), so a
     * default coordinator guards the same window instead of narrowing it. FILE needs an explicit
     * Stage job and original execution owner. Neither FILE nor SNAPSHOT has a periodic grant here.</p>
     */
    public static GcCoordinatorSettings defaults() {
        Map<GcDomain, Duration> retention = new EnumMap<>(GcDomain.class);
        retention.put(GcDomain.INDEX, Duration.ofDays(1));
        retention.put(GcDomain.MATERIALIZATION, Duration.ofDays(1));
        return new GcCoordinatorSettings(retention, List.of(GcDomain.INDEX, GcDomain.MATERIALIZATION));
    }
}
