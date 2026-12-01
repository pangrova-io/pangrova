package org.pangrova.connector.lance;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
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
        var selected = snapshots.select(session, requireTable(session, table));
        return new LancePartitionSplitSource(selected.table(), session, controlPlane,
                selected.publication().orElse(null), null, selected.workUnits());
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
        var selected = snapshots.select(session, handle);
        LanceReadSelection.requireSame(selected, binding);
        budget.check(selected.workUnits());
        return new LancePartitionSplitSource(selected.table(), session, controlPlane,
                selected.publication().orElseThrow(), budget, selected.workUnits());
    }

    private static LanceTableHandle requireTable(ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof LanceTableHandle lance)) {
            throw new IllegalArgumentException("Expected Lance table handle");
        }
        LanceSessionIdentity.requireTenant(session, lance.tenantId());
        return lance;
    }
}
