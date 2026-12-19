package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

/** Optional format-owned B-tree publication, independent of generic index artifacts and ranked search. */
@Internal
public interface ScalarIndexPublicationMetadata {
    /** Resolve the physical field on the current accepted version, never from a SQL column ordinal. */
    int scalarIndexFieldId(ConnectorSession session, ConnectorTableHandle table, long version, String field);

    /**
     * Publishes the exact B-tree transaction for an admitted original task.
     * The operation is not public admission and must not be invoked without an independently qualified release.
     */
    SourceSnapshot publishQualifiedScalarIndex(ConnectorSession session, ConnectorTableHandle table,
            int stableFieldId, String field, String index, SourceScalarIndexIntent.Budget budget,
            byte[] originalAuthorizationScope);
}
