package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

import java.time.Duration;

/**
 * SPI for exact physical garbage collection of one resource domain.
 *
 * <p>Each implementation owns a single category of physical data (index files,
 * materialization generations, FILE entries, snapshots). The domain retains
 * ownership of its eligibility and physical deletion rules, and it declares the
 * shortest retention it will ever apply itself; the coordinator grants a floor but
 * never loosens one.</p>
 *
 * <p>Implementations must be idempotent: a crash between the durable decision
 * and the physical delete must be safe to retry.</p>
 */
public interface PhysicalGcExecutor {

    /**
     * Identifies the resource domain this executor owns.
     */
    GcDomain domain();

    /**
     * Returns the shortest retention this domain applies on its own.
     *
     * <p>A coordinator grant shorter than this would ask the domain to collect resources
     * it still protects, so such a domain is declined rather than run.</p>
     *
     * @return nonnegative minimum retention owned by the domain. Zero is reserved for a domain
     *         without an age floor and cannot satisfy a positive periodic retention grant.
     */
    Duration minimumRetention();

    /**
     * Runs one exact physical GC pass.
     *
     * @param context current maintenance cycle metadata
     * @return domain-specific work counters
     */
    Result collectExact(ExactGcContext context);

    /**
     * Counts reported by one completed domain pass.
     *
     * @param collected orphan mappings cleaned for INDEX, collected resources for other domains
     * @param purged dropped indexes fully purged (INDEX only)
     * @param failed resource-level failures counted by the domain executor
     */
    record Result(int collected, int purged, int failed) {
        public Result {
            if (collected < 0 || purged < 0 || failed < 0) {
                throw new IllegalArgumentException("GC counters must not be negative");
            }
        }
    }
}
