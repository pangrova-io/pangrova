package org.pangrova.persistence.query.api.lineage;

import org.pangrova.common.api.annotation.Stable;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.util.List;
import java.util.Optional;

/** Read-only access to durable query lineage facts for client-facing lineage queries. */
@Stable(since = "1.0")
public interface LineageQueryRepository {

    /** Returns the frozen fact for an exact query identity, or empty when no such fact was appended. */
    Optional<QueryLineageFact> findByQueryId(String namespace, String queryId);

    /** Returns terminal facts whose lineage inputs reference the named dataset, most recent first. */
    List<QueryLineageFact> findBySourceDataset(String namespace, String datasetName, int limit);

    /** Returns terminal facts whose lineage outputs reference the named dataset, most recent first. */
    List<QueryLineageFact> findByTargetDataset(String namespace, String datasetName, int limit);
}
