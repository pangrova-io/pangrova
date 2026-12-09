package org.pangrova.coordinator.maintenance.enums;

/** Pass-level observation status for one physical GC domain. */
public enum DomainStatus {
        UNREGISTERED,
        NOT_SCHEDULED,
        NOT_RUN,
        COMPLETED,
        FAILED
    }
