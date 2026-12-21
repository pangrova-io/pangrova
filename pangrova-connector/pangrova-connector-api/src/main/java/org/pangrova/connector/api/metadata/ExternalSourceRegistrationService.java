package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;

/** Metadata-only exact external registration, never managed ownership or a physical deletion permit. */
@Experimental
public interface ExternalSourceRegistrationService {
    void register(ConnectorSession session, SchemaTableName table, String location, long version);

    void unregister(ConnectorSession session, SchemaTableName table);
}
