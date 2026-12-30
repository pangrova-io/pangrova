package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** One admitted ordinary write against its current declaration or exact committed parent. */
final class LanceManagedInsert extends LanceWriteSelection {
    private final Runnable revalidate;
    private final Optional<AcceptedSourceSnapshot> parent;
    private final Optional<ExactObjectRevision> manifest;

    LanceManagedInsert(LanceTableHandle table, ConnectorSession original, Optional<AcceptedSourceSnapshot> parent,
            Optional<ExactObjectRevision> manifest, Runnable revalidate) {
        super(table, original);
        this.parent = parent;
        this.manifest = manifest;
        this.revalidate = revalidate;
        LanceMetadata.requireManagedDeclaration(LanceReadSelection.declaration(table));
        table.columns().forEach(LanceColumn::requireManagedWriteSupported);
        if (LanceRealtimeTableDeclaration.declared(table.properties())
                || !table.datasetUri().endsWith("/" + table.tableId() + ".lance")
                || !table.datasetUri().startsWith("s3://") && !table.datasetUri().startsWith("oss://")) {
            throw new IllegalArgumentException("Expected a managed ordinary Lance declaration");
        }
    }

    @Override public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        revalidate.run();
        if (parent.isPresent()) {
            return new LanceOutputHandle(table, LanceMetadata.newAllocation(table, NativeWriteOperation.APPEND),
                    "INSERT", parent.orElseThrow(), null, manifest.orElseThrow(), LanceOutputHandle.newOrdinaryLimits());
        }
        return LanceMetadata.initialOutput(table, LanceMetadata.newAllocation(table, NativeWriteOperation.CREATE),
                "INSERT");
    }
}
