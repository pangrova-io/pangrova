package org.pangrova.coordinator.maintenance.enums;

/** Pass-level observation status for one physical GC domain. */
public enum DomainStatus {
    /** No executor is registered for this domain, so no resource was examined. */
    UNREGISTERED,
    /** An executor exists but the domain is absent from this cycle's priority order. */
    NOT_SCHEDULED,
    /** The domain was scheduled and the cycle ended before it ran. */
    NOT_RUN,
    /** Declined: the granted retention is looser than the domain's own protection. */
    DEFERRED_POLICY,
    /** The domain completed its pass and reported its counters. */
    COMPLETED,
    /** The captured authority retired after the domain started. */
    INTERRUPTED,
    /** The domain pass failed; no counter is trusted. */
    FAILED
}
