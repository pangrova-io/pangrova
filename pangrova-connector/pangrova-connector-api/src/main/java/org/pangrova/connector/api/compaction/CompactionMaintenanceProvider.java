package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** Optional connector provider of governed distributed compaction for one exact table. */
@Experimental
public interface CompactionMaintenanceProvider {

    /** Provides distributed compaction maintenance for the exact selected table and admitted run. */
    Optional<CompactionMaintenance> compactionMaintenance(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run);

    /** Resolves the optional provider without requiring the base metadata contract to depend on compaction. */
    static Optional<CompactionMaintenance> resolve(
            ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        return metadata instanceof CompactionMaintenanceProvider provider
                ? provider.compactionMaintenance(session, table, run) : Optional.empty();
    }
}
