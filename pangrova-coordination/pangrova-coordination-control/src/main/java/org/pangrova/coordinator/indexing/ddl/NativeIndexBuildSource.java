package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import java.util.Optional;

/** The exact retained read declaration used by both Native build shape and source enumeration. */
final class NativeIndexBuildSource {

    private NativeIndexBuildSource() {}

    static ConnectorReadSelection select(QualifiedTableName table, String snapshot,
            ConnectorSession session, ConnectorMetadata metadata) {
        var name = new SchemaTableName(table.schema(), table.table());
        var current = metadata.getPhysicalTableHandle(session, name);
        if (current == null) {
            throw validation("Native index source table disappeared: " + table);
        }
        boolean empty = SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(snapshot);
        var selector = empty ? current : current.withTimeTravelSnapshot(snapshot);
        if (!empty && selector == current) {
            throw validation("Connector cannot select the exact Native index source snapshot");
        }
        var selected = metadata.bindRead(session, selector);
        boolean matches = empty ? selected.state() == ReadSnapshotState.EMPTY
                : selected.state() == ReadSnapshotState.SNAPSHOT
                        && snapshot.equals(Long.toString(selected.snapshotId().orElseThrow()));
        if (!matches || !name.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()
                || selected.schemaIdentity().isEmpty()) {
            throw validation("Native index build requires an exact selected source snapshot and schema");
        }
        return selected;
    }

    /** Current-source owner is checked separately from a pinned historical selector. */
    static void requireCurrentOwner(org.pangrova.coordinator.task.ConnectorMetadataCompilation compilation,
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs, QualifiedTableName table,
            String tenantId, ConnectorSession session, NativeIndexReplacementSource previous) {
        compilation.execute(session, scoped -> {
            var deployment = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(
                    catalogs, table.catalog(), tenantId);
            requireCurrentOwner(table, scoped, deployment.queryCatalog(scoped).metadata(), previous);
            deployment.verifyCurrent();
            return Boolean.TRUE;
        });
    }

    private static void requireCurrentOwner(QualifiedTableName table, ConnectorSession session,
            ConnectorMetadata metadata, NativeIndexReplacementSource previous) {
        var name = new SchemaTableName(table.schema(), table.table());
        var handle = metadata.getPhysicalTableHandle(session, name);
        if (handle == null) throw validation("Current Native source owner is unavailable");
        var selected = metadata.bindRead(session, handle);
        if (selected.state() == ReadSnapshotState.UNVERSIONED || selected.schemaIdentity().isEmpty()
                || !name.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()) {
            throw validation("Current Native source owner is unavailable");
        }
        metadata.validateReadBinding(session, selected);
        requireReplacementSource(metadata, selected, previous);
    }

    static Optional<String> physicalOwner(ConnectorMetadata metadata, ConnectorReadSelection selected) {
        return selected.state() == ReadSnapshotState.EMPTY
                ? Optional.of(selected.sourceIdentity())
                : metadata.getIndexSupport().flatMap(support -> support.emptySelectedSourceIdentity(selected));
    }

    /** Every automatic replacement must prove its retained, exact predecessor. */
    static void requireReplacementSource(ConnectorMetadata metadata,
            ConnectorReadSelection selected, NativeIndexReplacementSource previous) {
        String observed = previous.requiresCurrentOwner()
                ? physicalOwner(metadata, selected).orElseThrow(() -> new IllegalStateException(
                        "Native replacement source owner evidence is unavailable"))
                : selected.sourceIdentity();
        if (!previous.identity().equals(observed)) {
            throw new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                    "Native replacement selects another source incarnation; explicit rebuild required");
        }
    }

    static void requireReplacementSource(ConnectorMetadata metadata, ConnectorReadSelection selected,
            Optional<NativeIndexReplacementSource> previous) {
        previous.ifPresent(source -> requireReplacementSource(metadata, selected, source));
    }

    static ConnectorTableMetadata.Column resolveColumn(
            IndexDescriptor descriptor, String columnName, ConnectorReadSelection selected) {
        var fields = selected.schemaIdentity().orElseThrow().fields();
        try {
            if (!IndexSchemaFingerprint.of(descriptor.columnNames(), fields)
                    .equals(descriptor.sourceSchemaFingerprint())) {
                throw validation("Native index selected schema differs from its persisted declaration");
            }
            return IndexSchemaFingerprint.resolveExactColumn(columnName, fields);
        } catch (IllegalArgumentException failure) {
            throw validation("Index column binding is unavailable: " + columnName, failure);
        }
    }

    private static PangrovaException validation(String message) {
        return new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR, message);
    }

    private static PangrovaException validation(String message, Throwable cause) {
        return new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR, message, cause);
    }
}
