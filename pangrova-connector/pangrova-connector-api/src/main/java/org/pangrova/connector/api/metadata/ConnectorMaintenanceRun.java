package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Identity of a running maintenance operation and the coordinator lease under which it was admitted. */
@Experimental
public record ConnectorMaintenanceRun(UUID tableId, UUID runId, String holder, long epoch, String versionBefore) {
    public ConnectorMaintenanceRun {
        Objects.requireNonNull(tableId);
        Objects.requireNonNull(runId);
        Objects.requireNonNull(versionBefore);
        if (holder == null || holder.isBlank() || epoch <= 0) {
            throw new IllegalArgumentException("Maintenance requires a fenced lease");
        }
    }

    /** Immutable admission details stored before connector dispatch. */
    public static Map<String, String> admission(String tenant, String holder, long epoch) {
        return Map.of("maintenance_tenant", tenant, "lease_holder", holder, "lease_epoch", Long.toString(epoch));
    }
}
