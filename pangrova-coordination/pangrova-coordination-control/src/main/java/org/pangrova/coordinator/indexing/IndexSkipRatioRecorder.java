package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;

/** Records how many splits index filtering skipped for the predicate columns of one table scan. */
@FunctionalInterface
public interface IndexSkipRatioRecorder {

    /**
     * Records one filtering observation.
     *
     * @param tenantId   tenant that owns the query
     * @param table      scanned table
     * @param columns    predicate columns the filter evaluated
     * @param considered splits offered to index filtering
     * @param kept       splits that survived filtering
     */
    void record(String tenantId, QualifiedTableName table, List<String> columns,
                long considered, long kept);
}
