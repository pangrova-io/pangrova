package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;

/** One immutable snapshot scan view shared by query and scalar-index readers. */
final class PaimonSnapshotScanView {
    private PaimonSnapshotScanView() {}

    /** Builds one operation-local SDK view from the already validated snapshot. */
    static FileStoreTable open(FileStoreTable table, PaimonTableHandle handle, Snapshot snapshot) {
        var schema = table.schema();
        var options = Options.fromMap(schema.options());
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(CoreOptions.SCAN_SNAPSHOT_ID, snapshot.id());
        CoreOptions.setDefaultValues(options);
        boolean currentSchema = "true".equals(handle.properties().get(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY));
        if (!currentSchema && schema.id() != snapshot.schemaId()) {
            schema = table.schemaManager().schema(snapshot.schemaId());
        }
        var scanSchema = schema.copy(options.toMap());
        SchemaValidation.validateTableSchema(scanSchema);

        return table.copy(scanSchema);
    }
}
