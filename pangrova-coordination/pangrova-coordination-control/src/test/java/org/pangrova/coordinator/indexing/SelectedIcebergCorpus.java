package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact small whole-object SDK source corpus for independent retrieval qualification. */
record SelectedIcebergCorpus(String identity, long snapshot, List<DataSplit> objects) {
    SelectedIcebergCorpus {
        objects = List.copyOf(objects);
    }

    static SelectedIcebergCorpus capture(IcebergConnector connector, SchemaTableName table, String queryId)
            throws Exception {
        var query = new TestConnectorQuery(queryId, "quality-review", "quality-review", Map.of());
        var session = query.session("cat", "db");
        var metadata = connector.getMetadata(session);
        metadata.beginQuery(query.authority());
        try {
            var selection = metadata.bindRead(session, metadata.getPhysicalTableHandle(session, table));
            assertThat(selection.sourceIdentity()).isNotBlank();
            long snapshot = selection.snapshotId().orElseThrow();
            List<DataSplit> objects = new ArrayList<>();
            var planned = connector.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(),
                    session, metadata, selection, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                while (!planned.isFinished()) {
                    for (var split : planned.getNextBatch(100)) {
                        var canonical = CanonicalConnectorSplit.from(split);
                        assertThat(canonical.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
                        assertThat(canonical.getDataObjectId()).isNotBlank();
                        assertThat(canonical.getStartOffset()).isZero();
                        var detail = canonical.getFileDetail().getIceberg();
                        assertThat(canonical.getLength()).isPositive().isEqualTo(detail.getDataFileSizeBytes());
                        assertThat(detail.getDeleteFilesCount()).isZero();
                        objects.add(canonical);
                    }
                }
            } finally {
                planned.close();
            }
            objects.sort(Comparator.comparing(DataSplit::getDataObjectId));
            assertThat(objects.stream().map(DataSplit::getDataObjectId)).doesNotHaveDuplicates();
            return new SelectedIcebergCorpus(selection.sourceIdentity(), snapshot, objects);
        } finally {
            query.seal();
            metadata.cleanupQuery(query.authority());
            query.retire();
        }
    }
}
