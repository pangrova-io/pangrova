package org.pangrova.connector.iceberg;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;

/** One connector-owned exact physical snapshot identity, shared by all materialization strategies. */
final class IcebergMaterializationSnapshotIdentity {
    // Preserve the admitted v1 identity transcript; its existing prefix is not a second route.
    private static final String TOKEN_PREFIX = "iceberg-affected-key-v1:";

    private IcebergMaterializationSnapshotIdentity() {}

    static String token(Table table, Snapshot snapshot) {
        return token(snapshot.snapshotId(), IcebergReadBinder.identity(table, snapshot));
    }

    static String token(long snapshotId, String identity) {
        return TOKEN_PREFIX + snapshotId + ":" + identity;
    }

    static boolean exact(String token) {
        return token.startsWith(TOKEN_PREFIX);
    }

    static long requireToken(Table table, String value) {
        if (!exact(value)) throw unavailable("Materialization requires an exact physical snapshot token");
        long id;
        try {
            var separator = value.indexOf(':', TOKEN_PREFIX.length());
            id = Long.parseLong(value.substring(TOKEN_PREFIX.length(), separator));
        } catch (NumberFormatException | IndexOutOfBoundsException invalid) {
            throw unavailable("Invalid materialization snapshot token");
        }
        var snapshot = table.snapshot(id);
        if (id <= 0 || snapshot == null || !token(table, snapshot).equals(value)) {
            throw unavailable("Materialization physical snapshot is unavailable");
        }
        return id;
    }

    static boolean matchesScope(SourceRef source, IcebergTableHandle handle) {
        return handle.schemaName().equals(source.schema()) && handle.tableName().equals(source.table())
                && handle.incrementalRange().isEmpty() && handle.pushedLimit() == 0;
    }

    static boolean matchesIdentity(Table table, Snapshot snapshot, ConnectorReadSelection selected,
            IcebergTableHandle handle, String tableUuid) {
        return handle.tableLocation().equals(table.location()) && snapshot != null
                && selected.sourceIdentity().equals(IcebergReadBinder.identity(table, snapshot))
                && selected.schemaIdentity().isPresent()
                && selected.schemaIdentity().orElseThrow().tableIdentity().formatTableUuid().equals(tableUuid)
                && snapshot.schemaId() != null && snapshot.schemaId() == table.schema().schemaId()
                && handle.schemaJson().equals(org.apache.iceberg.SchemaParser.toJson(table.schema()));
    }

    static long requireHeldShape(Table table, PinnedSource pinned, long heldId, String observedSchema) {
        long id = requireToken(table, pinned.snapshot().snapshotToken());
        if (id != heldId || !pinned.snapshot().schemaFingerprint().equals(observedSchema)) {
            throw unavailable("Materialization held endpoint differs from its admitted schema or identity");
        }
        return id;
    }

    static ConnectorReadSelection retainedRead(Table table, PinnedSource pinned, long heldId, String observedSchema) {
        long id = requireHeldShape(table, pinned, heldId, observedSchema);
        var source = pinned.source();
        var handle = IcebergTableHandleFactory.fromTable(source.schema(), source.table(), table).withSnapshotId(id);
        var read = IcebergReadBinder.bindData(table, handle, null);
        if (read.snapshotId().orElse(-1L) != id || read.schemaIdentity().isEmpty()
                || !read.sourceIdentity().equals(IcebergReadBinder.identity(table, table.snapshot(id)))) {
            throw unavailable("Materialization retained read selection lacks exact physical identity");
        }
        return read;
    }

    private static MaterializationSourceException unavailable(String message) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE, message);
    }
}
