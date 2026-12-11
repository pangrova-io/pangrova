package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

/** Optional format-owned original CREATE and independent event-store initialization capability. */
@Experimental
public interface RealtimeCdcTableInitialization {
    /** Returns the exact original accepted base version; zero is only the unmaterialized declaration. */
    long realtimeEventBaseVersion(ConnectorSession session, ConnectorTableHandle table);

    /** Initializes or independently reopens the original official event store before CREATE completes. */
    void initializeRealtimeEventTable(ConnectorSession session, ConnectorTableHandle table,
            byte[] originalAuthorizationScope);
}
