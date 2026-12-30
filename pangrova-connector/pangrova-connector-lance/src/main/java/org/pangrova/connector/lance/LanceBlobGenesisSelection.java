package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** A single managed Blob CREATE has no accepted parent, no ordinary-file grant and no retained input. */
final class LanceBlobGenesisSelection extends LanceWriteSelection {
    private final Runnable current;
    private final Runnable qualified;
    private final Function<List<String>, NativeDatasetInputSchema> schemas;
    private final List<String> declared;
    LanceBlobGenesisSelection(LanceTableHandle table, ConnectorSession session, Runnable current, Runnable qualified,
            Function<List<String>, NativeDatasetInputSchema> schemas) {
        super(table, session);
        this.current = current;
        this.qualified = qualified;
        this.schemas = schemas;
        declared = LanceManagedBlobDeclaration.qualifiedWriteColumns(table.properties(), table.columns());
        if (table.version() != 0 || table.revision() != 1 || table.rowCount() != 0) {
            throw new IllegalArgumentException("Blob GENESIS requires its original empty declaration");
        }
    }

    @Override public Optional<NativeOriginalInputLimits> sqlOriginalInputLimits(ConnectorSession session, ConnectorTableHandle target) {
        check(session, target);
        current.run();
        return Optional.of(LanceManagedBlobDeclaration.sqlLimits(0));
    }

    @Override public void requireOriginalInputWriteQualification(ConnectorSession session, ConnectorTableHandle target, boolean retained) {
        check(session, target);
        if (retained) throw new UnsupportedOperationException("Retained Blob input requires its exact accepted parent");
        current.run();
        qualified.run();
    }

    @Override public ConnectorOutputTableHandle beginOriginalInputInsert(ConnectorSession session,
            ConnectorTableHandle target, NativeOriginalInputLimits limits) {
        requireOriginalInputWriteQualification(session, target, false);
        var cap = LanceManagedBlobDeclaration.sqlLimits(0);
        if (limits.maximumRows() > cap.maximumRows() || limits.maximumObjectBytes() > cap.maximumObjectBytes()
                || limits.maximumTotalBytes() > cap.maximumTotalBytes() || limits.maximumObjects() > cap.maximumObjects()) {
            throw new IllegalArgumentException("Blob GENESIS exceeds the authenticated original declaration limits");
        }
        var output = new LanceOutputHandle(table, LanceMetadata.newAllocation(table, NativeWriteOperation.CREATE), "INSERT", null);
        var observed = schemas.apply(declared);
        var frozen = LanceManagedBlobDeclaration.allocate(output, observed, limits.maximumRows(), limits.maximumObjectBytes(),
                limits.maximumTotalBytes(), limits.maximumObjects());
        current.run();
        qualified.run();
        return output.withOriginalInput(frozen, false);
    }
}
