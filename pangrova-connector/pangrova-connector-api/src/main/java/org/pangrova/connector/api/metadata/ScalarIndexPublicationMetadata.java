package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

/** Optional format-owned B-tree publication, independent of generic index artifacts and ranked search. */
@Internal
public interface ScalarIndexPublicationMetadata {
    /** Sealed invalidation on the selected version, before any new build is authorized. */
    record InvalidatedBtree(SourceRetentionIdentity source, String index, int fieldId, String field) {
        public InvalidatedBtree {
            if (source == null || index == null || index.isBlank() || fieldId < 0 || field == null || field.isBlank()) {
                throw new IllegalArgumentException("Missing original invalidated scalar index declaration");
            }
        }
    }

    /** Requires the named invalidation to belong to the current accepted table and version. */
    InvalidatedBtree invalidatedBtree(ConnectorSession session, ConnectorTableHandle table, long version, String index);

    org.pangrova.connector.api.metadata.table.ConnectorTableHandle scalarIndexTable(
            ConnectorSession session, org.pangrova.connector.api.metadata.table.SchemaTableName table, long version);

    /** Resolve the physical field on the current accepted version, never from a SQL column ordinal. */
    int scalarIndexFieldId(ConnectorSession session, ConnectorTableHandle table, long version, String field);

    /**
     * Publishes the exact B-tree transaction for an admitted original task.
     * The operation is not public admission and must not be invoked without an independently qualified release.
     */
    SourceSnapshot publishQualifiedScalarIndex(ConnectorSession session, ConnectorTableHandle table,
            int stableFieldId, String field, String index, SourceScalarIndexIntent.Budget budget,
            byte[] originalAuthorizationScope, java.util.Optional<InvalidatedBtree> rebuild);
}
