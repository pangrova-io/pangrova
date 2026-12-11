package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;

/** Captures the actual input of an admitted direct Dataset read in the original query lineage owner. */
final class DatasetReadLineage {
    private DatasetReadLineage() {}

    /** A bounded physical page reads only its original selected source, not every retained member. */
    static void bindPhysical(QueryStateMachine state, TaskRequest exactRequest) {
        if (exactRequest.getSplitsCount() != 1) {
            throw new IllegalArgumentException("Physical Dataset page requires its single original selected split");
        }
        var split = exactRequest.getSplits(0);
        bind(state, split.getSourceId(), new SourceSnapshot(split.getConnectorId(), split.getSourceSnapshot()));
    }

    /** A materialized range reads the published Dataset itself, not its historical base sources. */
    static void bindMaterialized(QueryStateMachine state, Key key, String manifestSha256) {
        var id = key.id();
        var name = new QualifiedTableName(id.catalogName(), id.schemaName(), id.datasetName());
        // The logical Dataset manifest has no table-format connector. No physical object or URI
        // is part of this lineage; the original stored manifest is the exact read revision.
        bind(state, name.toString(), new SourceSnapshot(null, manifestSha256));
    }

    private static void bind(QueryStateMachine state, String logicalName, SourceSnapshot revision) {
        state.bindLineageMetadata(new QueryLineageMetadata(
                List.of(new QueryLineageMetadata.Dataset("pangrova", logicalName, List.of(), revision)), List.of()));
    }
}
