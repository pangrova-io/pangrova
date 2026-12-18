package org.pangrova.metadata.api.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** Host-only catalog probe of the original frozen V161 row; independent of any write or plugin capability. */
@Internal
@FunctionalInterface
public interface ExternalIcebergReadDiscovery {
    Optional<ExternalIcebergReadSnapshot> find(ConnectorSession session, SchemaTableName table, SelectCheck check);

    /** Bind only the authenticated primary metadata object, never the physical plan. */
    default ConnectorReadSelection bindDeclaration(ConnectorSession session, SchemaTableName table,
            SelectCheck check, ExternalIcebergReadSnapshot selected) {
        throw new UnsupportedOperationException("External Iceberg requires its qualified original planning route");
    }
}
