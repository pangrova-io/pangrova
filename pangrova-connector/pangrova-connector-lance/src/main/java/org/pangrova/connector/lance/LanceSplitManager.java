package org.pangrova.connector.lance;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import java.util.List;
import java.util.Optional;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;

/** Enumerates bounded physical manifest partitions from an immutable table handle. */
public final class LanceSplitManager implements ConnectorSplitManager {
    private final Optional<NativeDatasetControlPlane> controlPlane;
    private final LanceSnapshotResolver snapshots;

    LanceSplitManager(Optional<NativeDatasetControlPlane> controlPlane,
            java.util.function.Supplier<LanceCatalogStore> store, String catalog, String warehouse) {
        this(controlPlane, new LanceSnapshotResolver(store, controlPlane, catalog, warehouse));
    }

    LanceSplitManager(Optional<NativeDatasetControlPlane> controlPlane, LanceSnapshotResolver snapshots) {
        this.controlPlane = java.util.Objects.requireNonNull(controlPlane);
        this.snapshots = java.util.Objects.requireNonNull(snapshots);
    }
    @Override public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction,
            ConnectorSession session, ConnectorTableHandle table, DynamicFilter dynamicFilter, Constraint constraint) {
        var budget = SplitPlanningBudget.standard();
        var selected = snapshots.selectData(session, requireTable(session, table), budget);
        return new QuerySplits(new LancePartitionSplitSource(selected, session, controlPlane, budget));
    }

    /** Validate and enumerate one authoritative observation, never two independent manifest probes. */
    @Override public ConnectorSplitSource getBoundSplits(ConnectorTransactionHandle transaction,
            ConnectorSession session, ConnectorMetadata metadata, ConnectorReadSelection binding,
            DynamicFilter dynamicFilter, Constraint constraint, SplitPlanningBudget budget) {
        budget.check(0);
        if (binding.state() == ReadSnapshotState.EMPTY) {
            throw new IllegalArgumentException("An empty binding has no splits to enumerate");
        }
        var handle = requireTable(session, binding.handle());
        if (!(metadata instanceof LanceMetadata lance) || !lance.ownsReadContext(snapshots)) {
            // A foreign metadata adapter must still honor its own explicit validation contract.
            metadata.validateReadBinding(session, binding);
        }
        var selected = snapshots.selectData(session, handle, budget);
        LanceReadSelection.requireSame(selected, binding);
        budget.check(selected.workUnits());
        return new QuerySplits(new LancePartitionSplitSource(selected, session, controlPlane, budget));
    }

    /**
     * Only prune SQL work after the complete physical page has passed the manifest, cursor,
     * cardinality and budget checks. A fully pruned page can still have a continuation.
     * The retained physical cursor must continue to enumerate every original descriptor.
     */
    record QuerySplits(LancePartitionSplitSource physical) implements ConnectorSplitSource {
        @Override public List<ConnectorSplit> getNextBatch(int maxSize) {
            return physical.getNextBatch(maxSize).stream().filter(split -> {
                var partition = ((LanceDataSplit) split).partition();
                return partition.visibleRows().orElse(partition.physicalRows()) > 0;
            }).toList();
        }

        @Override public boolean isFinished() { return physical.isFinished(); }
        @Override public void close() { physical.close(); }
    }

    private static LanceTableHandle requireTable(ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof LanceTableHandle lance)) {
            throw new IllegalArgumentException("Expected Lance table handle");
        }
        LanceSessionIdentity.requireTenant(session, lance.tenantId());
        return lance;
    }
}
