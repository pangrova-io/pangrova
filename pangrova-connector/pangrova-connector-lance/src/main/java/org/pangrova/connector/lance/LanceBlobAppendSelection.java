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

/** An eager P2 append against an independently selected native parent; no ordinary-file grant. */
final class LanceBlobAppendSelection extends LanceWriteSelection {
    private final org.pangrova.connector.api.metadata.AcceptedSourceSnapshot parent;
    private final Runnable current;
    private final Runnable qualified;
    private final Function<List<String>, NativeDatasetInputSchema> schemas;
    private final List<String> declared;
    LanceBlobAppendSelection(LanceTableHandle table, ConnectorSession session, org.pangrova.connector.api.metadata.AcceptedSourceSnapshot parent, Runnable current, Runnable qualified,
            Function<List<String>, NativeDatasetInputSchema> schemas) {
        super(table, session);
        this.parent=parent;
        this.current = current;
        this.qualified = qualified;
        this.schemas = schemas;
        declared = LanceManagedBlobDeclaration.qualifiedWriteColumns(table.properties(), table.columns());
        if (table.version() <= 0 || table.version()!=parent.version() || table.revision()!=Math.addExact(table.version(),1) || table.rowCount()<=0) {
            throw new IllegalArgumentException("Blob APPEND requires its original positive parent");
        }
    }

    @Override public Optional<NativeOriginalInputLimits> sqlOriginalInputLimits(ConnectorSession session, ConnectorTableHandle target) {
        check(session, target);
        current.run();
        return Optional.of(LanceManagedBlobDeclaration.extentSqlLimits(table.rowCount()));
    }

    @Override public void requireOriginalInputWriteQualification(ConnectorSession session, ConnectorTableHandle target, boolean retained) {
        check(session, target);
        if (retained) throw new UnsupportedOperationException("Retained Blob input requires an original held read; eager APPEND cannot supply one");
        current.run();
        qualified.run();
    }

    @Override public ConnectorOutputTableHandle beginOriginalInputInsert(ConnectorSession session,
            ConnectorTableHandle target, NativeOriginalInputLimits limits) {
        requireOriginalInputWriteQualification(session, target, false);
        var cap = LanceManagedBlobDeclaration.extentSqlLimits(table.rowCount());
        if (limits.maximumRows() > cap.maximumRows() || limits.maximumObjectBytes() > cap.maximumObjectBytes()
                || limits.maximumTotalBytes() > cap.maximumTotalBytes() || limits.maximumObjects() > cap.maximumObjects()) {
            throw new IllegalArgumentException("Blob APPEND exceeds the authenticated original declaration limits");
        }
        var output = new LanceOutputHandle(table, LanceMetadata.newAllocation(table, NativeWriteOperation.APPEND), "INSERT", parent);
        var observed = schemas.apply(declared);
        var frozen = LanceManagedBlobDeclaration.allocate(output, observed, limits.maximumRows(), limits.maximumObjectBytes(),
                limits.maximumTotalBytes(), limits.maximumObjects());
        current.run();
        qualified.run();
        return output.withOriginalInput(frozen, true);
    }
}
