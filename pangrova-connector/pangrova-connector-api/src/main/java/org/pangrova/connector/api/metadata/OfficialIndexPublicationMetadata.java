package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

/** Optional format-owned official index publication, separate from Pangrova index artifacts. */
@Internal
public interface OfficialIndexPublicationMetadata {
    /** Resolve a declared field through the exact snapshot's original manifest. */
    int officialIndexFieldId(ConnectorSession session, ConnectorTableHandle table, long version, String field,
            SourceOfficialIndexIntent.Specification specification);

    /**
     * Publishes one typed index against the exact accepted table and stable field.
     * The original admitted query supplies its authorization scope and its budget.
     * Implementations must require independent runtime qualification and original publication evidence.
     */
    SourceSnapshot publishQualifiedOfficialIndex(ConnectorSession session, ConnectorTableHandle table,
            int stableFieldId, String field, String index, SourceOfficialIndexIntent.Specification specification,
            SourceOfficialIndexIntent.Budget budget, byte[] originalAuthorizationScope);
}
