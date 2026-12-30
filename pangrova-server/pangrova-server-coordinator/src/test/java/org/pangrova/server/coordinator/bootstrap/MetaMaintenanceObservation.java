package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.util.Objects;
import java.util.UUID;

/** Decode only the original Meta frames selected by the independently enrolled process. */
public final class MetaMaintenanceObservation {
    private MetaMaintenanceObservation() {}

    public static UUID latestCompact(byte[] encoded, UUID table) {
        var summary = MaintenanceRecords.summary(ByteString.copyFrom(encoded), table);
        return Objects.requireNonNull(summary.operations().get(MaintenanceOperation.COMPACT));
    }

    /** Observe the exact original re-cluster run before or after its real terminal transition. */
    public static TableMaintenanceRun recluster(byte[] encoded, UUID run) {
        var record = MaintenanceRecords.run(ByteString.copyFrom(encoded), run).value();
        if (record.operation() != MaintenanceOperation.RECLUSTER) {
            throw new IllegalStateException("Not the original re-cluster run");
        }
        return record;
    }

    public static TableMaintenanceRun compact(byte[] encoded, UUID table, UUID run) {
        var record = compact(encoded, run);
        if (!table.equals(record.tableId())) throw new IllegalStateException("Compaction table changed");
        return record;
    }

    public static TableMaintenanceRun compact(byte[] encoded, UUID run) {
        var record = MaintenanceRecords.run(ByteString.copyFrom(encoded), run).value();
        if (record.operation() != MaintenanceOperation.COMPACT || record.finishedAt() == null) {
            throw new IllegalStateException("Missing original compaction terminal");
        }
        return record;
    }
}
