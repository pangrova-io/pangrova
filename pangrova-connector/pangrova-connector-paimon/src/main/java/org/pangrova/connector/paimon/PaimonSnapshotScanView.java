package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;

import java.util.List;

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
        if (!currentSchema) {
            if (schema.id() != snapshot.schemaId()) {
                schema = table.schemaManager().schema(snapshot.schemaId());
                restoreSelectedFieldOptions(options, schema);
            }
            PaimonReadSchema.requireBoundHistoricalSchema(handle, schema);
        }
        return openSchema(table, schema, options);
    }

    /** The selected append interval has the same historical field contract as a snapshot read. */
    static FileStoreTable openIncremental(FileStoreTable table, PaimonTableHandle handle,
            Snapshot target, SnapshotRange range) {
        var options = Options.fromMap(table.options());
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(CoreOptions.SCAN_MODE, CoreOptions.StartupMode.INCREMENTAL);
        options.set(CoreOptions.INCREMENTAL_BETWEEN, range.fromInclusive() + "," + range.toInclusive());
        var schema = table.schemaManager().schema(target.schemaId());
        if (schema.id() != table.schema().id()) {
            restoreSelectedFieldOptions(options, schema);
        }
        PaimonReadSchema.requireBoundHistoricalSchema(handle, schema);
        return openSchema(table, schema, options);
    }

    private static FileStoreTable openSchema(FileStoreTable table, TableSchema schema, Options options) {
        var scanSchema = schema.copy(options.toMap());
        SchemaValidation.validateTableSchema(scanSchema);
        return table.copy(scanSchema);
    }

    private static void restoreSelectedFieldOptions(Options options, TableSchema selected) {
        // Match the SDK's time-travel schema-field reconciliation, without
        // re-selecting the already validated snapshot or reopening its FileIO.
        // Keep current operational options; only schema-bound declarations (and
        // their official aliases) come from the immutable historical schema.
        // Pangrova's ARRAY/VECTOR/VARIANT declarations are column-owned too.
        // A later rename/drop cannot change the logical types of a frozen historical schema.
        for (String key : List.copyOf(options.toMap().keySet())) {
            if (PaimonTypeMapper.isColumnProperty(key)) options.remove(key);
        }
        selected.options().forEach((key, value) -> {
            if (PaimonTypeMapper.isColumnProperty(key)) options.setString(key, value);
        });
        for (var fieldOption : List.of(CoreOptions.VECTOR_FIELD, CoreOptions.BLOB_FIELD,
                CoreOptions.BLOB_DESCRIPTOR_FIELD, CoreOptions.BLOB_VIEW_FIELD)) {
            restoreFieldOption(options, selected, fieldOption.key());
            for (var alias : fieldOption.fallbackKeys()) {
                restoreFieldOption(options, selected, alias.getKey());
            }
        }
    }

    private static void restoreFieldOption(Options options, TableSchema selected, String key) {
        var value = selected.options().get(key);
        if (value == null) {
            options.remove(key);
        } else {
            options.setString(key, value);
        }
    }
}
