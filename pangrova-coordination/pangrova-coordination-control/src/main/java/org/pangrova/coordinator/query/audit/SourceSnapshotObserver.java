package org.pangrova.coordinator.query.audit;

/**
 * Records the exact source revision each dispatched split pinned for one query.
 *
 * <p>The dispatch layer reports what the wire split carries; the lineage owner decides how the
 * revision joins the captured logical lineage.</p>
 */
public interface SourceSnapshotObserver {

    /**
     * Records one observed source revision.
     *
     * @param queryId     query that dispatched the split
     * @param sourceId    qualified source identity the split belongs to
     * @param connectorId connector that produced the revision, or null when the split does not carry one
     * @param identity    connector-scoped revision identity
     */
    void observe(String queryId, String sourceId, String connectorId, String identity);
}
