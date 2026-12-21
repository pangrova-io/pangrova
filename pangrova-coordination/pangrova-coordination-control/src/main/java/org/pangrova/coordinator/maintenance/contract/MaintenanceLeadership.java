package org.pangrova.coordinator.maintenance.contract;

import java.util.OptionalLong;

/** Grants the current durable maintenance epoch, or no authority when leadership is unavailable. */
@FunctionalInterface
public interface MaintenanceLeadership {
    /** Acquire or renew the lease at each domain boundary. */
    OptionalLong acquireOrRenewEpoch();
}
