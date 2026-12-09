package org.pangrova.connector.api.compaction;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** Optional connector binding that plans governed distributed compaction for one exact table. */
public interface CompactionBinding {

    /** Binds distributed compaction maintenance to the exact selected table and admitted run. */
    Optional<CompactionMaintenance> compactionMaintenance(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run);

    /** Resolves the optional binding without requiring the base metadata contract to depend on compaction. */
    static Optional<CompactionMaintenance> resolve(
            ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        return metadata instanceof CompactionBinding binding
                ? binding.compactionMaintenance(session, table, run) : Optional.empty();
    }
}
