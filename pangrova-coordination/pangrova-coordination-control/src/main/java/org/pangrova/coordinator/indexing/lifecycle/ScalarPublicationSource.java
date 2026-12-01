package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.coordinator.indexing.IndexGenerationPublisher;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;

import java.util.Optional;

/** Exact selected-source provenance for scalar maintenance, independent of numeric snapshot IDs. */
final class ScalarPublicationSource {
    private ScalarPublicationSource() {}

    static Optional<ConnectorReadSelection> retained(
            IndexDescriptor descriptor, IndexGenerationManifest active, ConnectorAccessorResolver accessors,
            SnapshotAwareMetadata metadata) {
        if (active.generation() != descriptor.generation() || active.sourceSnapshot().isBlank()
                || !IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER.equals(active.format().writerBuildId())) {
            return Optional.empty();
        }
        try {
            if (metadata.relation(active.sourceSnapshot(), active.sourceSnapshot()) != SnapshotRelation.SAME) {
                return Optional.empty();
            }
        } catch (SnapshotExpiredException expired) {
            return Optional.empty();
        }
        var selected = accessors.selectScalarRead(
                descriptor.withBuildSnapshotId(active.sourceSnapshot(), descriptor.updatedAt()));
        if (!active.sourceId().equals(selected.sourceIdentity()) || !matchesDeclaration(descriptor, selected)) {
            return Optional.empty();
        }
        return Optional.of(selected);
    }

    /** Unknown observations cannot be substituted with an empty source. */
    static Optional<ConnectorReadSelection> current(IndexDescriptor descriptor, ConnectorAccessorResolver accessors) {
        try {
            return accessors.selectCurrentRead(descriptor.catalogName(),
                    new SchemaTableName(descriptor.schemaName(), descriptor.tableName()));
        } catch (ConnectorException unavailable) {
            return switch (unavailable.getErrorCode()) {
                case CONNECTOR_TABLE_NOT_FOUND, CONNECTOR_SNAPSHOT_NOT_FOUND, CONNECTOR_UNSUPPORTED_OPERATION ->
                        Optional.empty();
                default -> throw unavailable;
            };
        }
    }

    /** A blank snapshot string alone is not proof of an empty source or its owner. */
    static boolean exactEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (active == null || !active.indexId().equals(descriptor.indexId())
                || active.generation() != descriptor.generation()
                || !active.sourceSnapshot().isEmpty()
                || !"".equals(descriptor.lastIndexedSnapshotId())
                || !IndexGenerationPublisher.hasExactFormat(descriptor, active)) {
            return false;
        }
        return true;
    }

    static boolean matchesEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, ConnectorReadSelection target) {
        if (!exactEmptyBase(descriptor, active) || !matchesDeclaration(descriptor, target)) return false;
        if (target.state() == ReadSnapshotState.EMPTY) {
            return active.sourceId().equals(target.sourceIdentity());
        }
        return target.state() == ReadSnapshotState.SNAPSHOT
                && accessors.emptyScalarSourceIdentity(descriptor.catalogName(), target)
                        .filter(active.sourceId()::equals).isPresent();
    }

    static boolean sameSelection(ConnectorReadSelection left, ConnectorReadSelection right) {
        return left.state() == right.state() && left.snapshotId().equals(right.snapshotId())
                && left.sourceIdentity().equals(right.sourceIdentity())
                && left.schemaIdentity().equals(right.schemaIdentity());
    }

    static boolean matchesDeclaration(IndexDescriptor descriptor, ConnectorReadSelection source) {
        return source.schemaIdentity().map(schema -> {
            try {
                return IndexSchemaFingerprint.of(descriptor.columnNames(), schema.fields())
                        .equals(descriptor.sourceSchemaFingerprint());
            } catch (IllegalArgumentException missingField) {
                return false;
            }
        }).orElse(false);
    }

    /**
     * Necessary owner and schema equality, not a cross-version value proof.
     * SELECTED_SOURCE evidence still requires the connector's pairwise proof.
     */
    static boolean sameReusableOwner(ConnectorReadSelection prior, ConnectorReadSelection target) {
        return prior.schemaIdentity().isPresent() && prior.schemaIdentity().equals(target.schemaIdentity());
    }
}
