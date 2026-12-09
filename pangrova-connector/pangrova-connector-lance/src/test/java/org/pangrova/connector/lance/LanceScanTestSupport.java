package org.pangrova.connector.lance;

import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.List;
import java.util.OptionalLong;

/** Shared scan-only control adapter for genuine test data and bounded split tests. */
final class LanceScanTestSupport {
    private LanceScanTestSupport() {}

    @FunctionalInterface interface Scan {
        NativeDatasetScanPage read(AcceptedSourceSnapshot snapshot, OptionalLong after, int limit);
    }

    @FunctionalInterface interface BudgetedScan {
        NativeDatasetScanPage read(AcceptedSourceSnapshot snapshot, OptionalLong after, int limit,
                SplitPlanningBudget budget);
    }

    static NativeDatasetControlPlane control(Scan scan) {
        return controlWithBudget((snapshot, after, limit, budget) -> scan.read(snapshot, after, limit));
    }

    static NativeDatasetControlPlane controlWithBudget(BudgetedScan scan) {
        return new NativeDatasetControlPlane() {
            @Override public NativeDatasetScanPage scanPartitions(ConnectorSession session,
                    AcceptedSourceSnapshot snapshot, OptionalLong after, int limit, SplitPlanningBudget budget) {
                return scan.read(snapshot, after, limit, budget);
            }
            @Override public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns) {
                throw new AssertionError("Not a schema operation");
            }
            @Override public void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation) {
                throw new AssertionError("Not a cleanup operation");
            }
            @Override public NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
                    List<byte[]> fragments, DistributedWriteCommitContext context, SourcePublicationReservation reservation) {
                throw new AssertionError("Not a write operation");
            }
        };
    }
}
