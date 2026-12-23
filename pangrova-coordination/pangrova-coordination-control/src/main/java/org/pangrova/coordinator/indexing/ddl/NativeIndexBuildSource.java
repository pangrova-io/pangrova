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
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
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
        requireReplacementSource(requireSourceProof(metadata, session, selected), previous);
    }

    /** The same exact physical owner captured in the read must survive connector revalidation. */
    static NativeSourceIdentity requireSourceProof(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorReadSelection selected) {
        var expected = selected.physicalOwner().orElseThrow(() ->
                new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                        "Native selected source has no physical owner evidence"));
        var owner = metadata.getScopedIndexSupport(session)
                .flatMap(support -> support.validateSelectedSourceOwner(selected))
                .filter(expected::equals).orElseThrow(() ->
                        new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                                "Native selected physical owner cannot be revalidated"));
        return new NativeSourceIdentity(selected.sourceIdentity(), owner.identity());
    }

    /** Every observation in one pinned compilation must identify the same exact selected source and owner. */
    static void requireSameSourceProof(NativeSourceIdentity expected, NativeSourceIdentity observed) {
        if (!expected.equals(observed)) {
            throw new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                    "Native source identity changed during exact pinned compilation");
        }
    }

    static void requireReplacementSource(NativeSourceIdentity observed, NativeIndexReplacementSource previous) {
        boolean matches = previous.requiresCurrentOwner()
                ? previous.sourceProof().ownerIdentity().equals(observed.ownerIdentity())
                : previous.sourceProof().equals(observed);
        if (!matches) {
            throw new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                    "Native replacement selects another source incarnation; explicit rebuild required");
        }
    }

    static void requireReplacementSource(
            NativeSourceIdentity observed, Optional<NativeIndexReplacementSource> previous) {
        previous.ifPresent(source -> requireReplacementSource(observed, source));
    }

    static ConnectorTableMetadata.Column resolveColumn(
            IndexDescriptor descriptor, String columnName, ConnectorReadSelection selected) {
        return resolveColumn(descriptor, columnName, selected, false);
    }

    static ConnectorTableMetadata.Column resolveColumn(IndexDescriptor descriptor, String columnName,
            ConnectorReadSelection selected, boolean bindGeneratedInput) {
        var fields = selected.schemaIdentity().orElseThrow().fields();
        try {
            if (!IndexSchemaFingerprint.of(descriptor.columnNames(), fields)
                    .equals(descriptor.sourceSchemaFingerprint())) {
                throw validation("Native index selected schema differs from its persisted declaration");
            }
            var column = IndexSchemaFingerprint.resolveExactColumn(columnName, fields);
            if (!bindGeneratedInput && !org.pangrova.coordinator.indexing.PhysicalIndexColumnAuthority.supports(
                    selected, java.util.List.of(column.name()))) {
                throw validation("Native index requires physical stored input, not an unbound generated overlay");
            }
            return column;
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
